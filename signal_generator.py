"""
HSF Signal Generator Component
Implements three independent signal lanes with convergence logic
"""
import asyncio
import ccxt.async_support as ccxt
import pandas as pd
import numpy as np
from typing import Dict, List, Tuple, Optional
from dataclasses import dataclass
import logging
from datetime import datetime, timezone, timedelta
from sklearn.ensemble import IsolationForest
import json

# Import our Firebase manager
from firebase_setup import FirebaseManager

logger = logging.getLogger(__name__)

@dataclass
class Signal:
    """Structured signal data class"""
    signal_id: str
    timestamp: datetime
    asset: str
    confidence: float
    lanes: List[int]
    current_price: float
    liquidity_depth: float
    predicted_slippage: float
    expected_volatility: float
    metadata: Dict[str, any]
    
    def to_firestore_dict(self) -> Dict:
        """Convert to Firestore-compatible dictionary"""
        return {
            'signal_id': self.signal_id,
            'timestamp': self.timestamp,
            'asset': self.asset,
            'confidence': float(self.confidence),
            'lanes': self.lanes,
            'current_price': float(self.current_price),
            'liquidity_depth': float(self.liquidity_depth),
            'predicted_slippage': float(self.predicted_slippage),
            'expected_volatility': float(self.expected_volatility),
            'metadata': self.metadata,
            'processed': False,
            'expires_at': self.timestamp + timedelta(minutes=5)
        }

class SignalGenerator:
    """Main signal generation engine with three convergence lanes"""
    
    def __init__(self, exchange_id: str = 'binance'):
        self.exchange = getattr(ccxt, exchange_id)({
            'enableRateLimit': True,
            'options': {'defaultType': 'spot'}
        })
        self.firebase = FirebaseManager()
        self.signal_queue = self.firebase.get_signal_queue()
        
        # Configuration
        self.scan_symbols = []  # Will be populated from exchange
        self.min_confidence = 0.7
        self.required_lanes = 3  # All 3 lanes must converge
        
        # Lane weights (calibrated in Phase 1)
        self.lane_weights = {
            'momentum': 0.35,
            'order_book': 0.35,
            'catalyst': 0.30
        }
        
        # Historical data for anomaly detection
        self.price_history: Dict[str, List[float]] = {}
        self.volume_history: Dict[str, List[float]] = {}
        
        logger.info("HSF Signal Generator initialized")
    
    async def initialize(self):
        """Initialize exchange connection and fetch symbols"""
        try:
            markets = await self.exchange.load_markets()
            # Filter for USDT pairs with reasonable volume
            self.scan_symbols = [
                symbol for symbol in markets.keys() 
                if symbol.endswith('/USDT') and 
                markets[symbol].get('active', False) and
                markets[symbol].get('info', {}).get('quoteVolume', 0) > 100000  # $100k daily volume
            ]
            logger.info(f"Loaded {len(self.scan_symbols)} symbols for scanning")
            
            # Initialize history buffers
            for symbol in self.scan_symbols[:50]:  # Limit to top 50 for memory
                self.price_history[symbol] = []
                self.volume_history[symbol] = []
                
        except Exception as e:
            logger.error(f"Failed to initialize exchange: {str(e)}")
            raise
    
    async def scan_assets(self):
        """Main scanning loop - runs every 30 seconds"""
        while True:
            try:
                logger.debug("Starting asset scan cycle")
                
                # Process symbols in batches to avoid rate limits
                batch_size = 10
                for i in range(0, len(self.scan_symbols), batch_size):
                    batch = self.scan_symbols[i:i+batch_size]
                    tasks = [self._analyze_symbol(symbol) for symbol in batch]
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    
                    # Process results
                    for symbol, result in zip(batch, results):
                        if isinstance(result, Exception):
                            logger.warning(f"Error analyzing {symbol}: {str(result)}")
                            continue
                        
                        if result:  # Signal generated
                            await self._queue_signal(result)
                
                logger.debug(f"Scan cycle complete. Processed {len(self.scan_symbols)} symbols")
                
            except Exception as e:
                logger.error(f"Scan cycle failed: {str(e)}")
                self.firebase.log_incident('signal_generator', 'critical', 
                                         f'Scan cycle failed: {str(e)}')
            
            await asyncio.sleep(30)  # Scan every 30 seconds
    
    async def _analyze_symbol(self, symbol: str) -> Optional[Signal]:
        """Analyze a single symbol and generate signal if conditions met"""
        try:
            # Fetch data concurrently
            ticker_task = self.exchange.fetch_ticker(symbol)
            ohlcv_task = self.exchange.fetch_ohlcv(symbol, '5m', limit=50)
            order_book_task = self.exchange.fetch_order_book(symbol, limit=20)
            
            ticker, ohlcv, order_book = await asyncio.gather(
                ticker_task, ohlcv_task, order_book_task
            )
            
            # Update history
            self._update_history(symbol, ticker['last'], ticker['quoteVolume'])
            
            # Run lane analyses
            lane_results = {
                1: await self._lane_momentum(symbol, ohlcv),
                2: await self._lane_order_book(symbol, order_book),
                3: await self._lane_catalyst(symbol, ticker)
            }
            
            # Check if all lanes are positive
            positive_lanes = [lane for lane, result in lane_results.items() if result['signal']]
            
            if len(positive_lanes) >= self.required_lanes:
                # Calculate composite confidence
                confidences = []
                for lane in positive_lanes:
                    conf = lane_results[lane]['confidence']
                    # Apply lane weights
                    if lane == 1:
                        conf *= self.lane_weights['momentum']
                    elif lane == 2:
                        conf *= self.lane_weights['order_book']
                    elif lane == 3:
                        conf *= self.lane_weights['catalyst']
                    confidences.append(conf)
                
                composite_confidence = np.mean(confidences) if confidences else 0
                
                if composite_confidence >= self.min_confidence:
                    # Calculate liquidity and slippage
                    liquidity_depth = self._calculate_liquidity(order_book)
                    predicted_slippage = self._predict_slippage(order_book, ticker['last'])
                    expected_volatility = self._calculate_volatility(symbol)
                    
                    # Generate signal
                    signal_id = f"HSF_{int(datetime.now(timezone.utc).timestamp())}_{symbol.replace('/', '_')}"
                    
                    signal = Signal(
                        signal_id=signal_id,
                        timestamp=datetime.now(timezone.utc),
                        asset=symbol,
                        confidence=composite_confidence,
                        lanes=positive_lanes,
                        current_price=ticker['last'],
                        liquidity_depth=liquidity_depth,
                        predicted_slippage=predicted_slippage,
                        expected_volatility=expected_volatility,
                        metadata={
                            'lane_details': {lane: lane_results[lane] for lane in positive_lanes},
                            'bid_ask_spread': order_book['asks'][0][0] - order_book['bids'][0][0],
                            'volume_24h': ticker['quoteVolume']
                        }
                    )
                    
                    logger.info(f"HSF Signal generated: {symbol} - Confidence: {composite_confidence:.2f}")
                    return signal
            
            return None
            
        except Exception as e:
            logger.warning(f"Failed to analyze {symbol}: {str(e)}")
            return None
    
    async def _lane_momentum(self, symbol: str, ohlcv: List) -> Dict:
        """Lane 1: Momentum and breakout detection"""
        try:
            if len(ohlcv) < 20:
                return {'signal': False, 'confidence': 0, 'reason': 'insufficient_data'}
            
            df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
            
            # Calculate indicators
            df['sma_20'] = df['close'].rolling(window=20).mean()