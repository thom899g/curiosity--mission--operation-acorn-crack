"""
HSF Firebase Infrastructure Setup
Initializes Firestore database with proper collections and security rules
"""
import firebase_admin
from firebase_admin import credentials, firestore
from google.cloud.firestore_v1 import FieldFilter
from typing import Dict, Any, Optional
import logging
import os
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

class FirebaseManager:
    """Manages Firebase connection and provides access to Firestore collections"""
    
    def __init__(self, credential_path: Optional[str] = None):
        """Initialize Firebase with service account credentials"""
        if not firebase_admin._apps:
            if credential_path and os.path.exists(credential_path):
                cred = credentials.Certificate(credential_path)
            else:
                # Try environment variable or default location
                cred = credentials.ApplicationDefault()
            
            try:
                firebase_admin.initialize_app(cred)
                logger.info("Firebase initialized successfully")
            except Exception as e:
                logger.error(f"Firebase initialization failed: {str(e)}")
                raise
        
        self.db = firestore.client()
        self._ensure_collections()
    
    def _ensure_collections(self) -> None:
        """Create required collections if they don't exist"""
        required_collections = [
            'signals_queue',
            'executed_trades', 
            'system_state',
            'incidents',
            'signal_analytics'
        ]
        
        # Create dummy documents to initialize collections
        for collection in required_collections:
            try:
                doc_ref = self.db.collection(collection).document('_init')
                doc_ref.set({
                    'initialized_at': datetime.now(timezone.utc),
                    'system': 'HSF-Alpha-Engine'
                }, merge=True)
                logger.debug(f"Verified collection: {collection}")
            except Exception as e:
                logger.warning(f"Could not verify collection {collection}: {str(e)}")
    
    def get_signal_queue(self) -> firestore.CollectionReference:
        """Returns reference to signals queue collection"""
        return self.db.collection('signals_queue')
    
    def get_executed_trades(self) -> firestore.CollectionReference:
        """Returns reference to executed trades collection"""
        return self.db.collection('executed_trades')
    
    def get_system_state(self) -> firestore.DocumentReference:
        """Returns reference to system state document"""
        return self.db.collection('system_state').document('hsf_engine')
    
    def log_incident(self, component: str, severity: str, message: str, 
                    data: Optional[Dict] = None) -> str:
        """Log system incident to Firestore with standardized format"""
        incident_ref = self.db.collection('incidents').document()
        
        incident_data = {
            'timestamp': datetime.now(timezone.utc),
            'component': component,
            'severity': severity,  # 'critical', 'warning', 'info'
            'message': message,
            'resolved': False,
            'data': data or {}
        }
        
        try:
            incident_ref.set(incident_data)
            logger.warning(f"HSF Incident logged: {severity} - {message}")
            return incident_ref.id
        except Exception as e:
            logger.error(f"Failed to log incident: {str(e)}")
            return ""
    
    def update_hsf_balance(self, amount_change: float, trade_id: str = "") -> bool:
        """Atomically update HSF fund balance with trade logging"""
        system_ref = self.get_system_state()
        
        try:
            @firestore.transactional
            def update_in_transaction(transaction, system_ref):
                snapshot = system_ref.get(transaction=transaction)
                current_data = snapshot.to_dict() or {}
                
                # Initialize if not exists
                current_balance = current_data.get('hsf_balance', 0.0)
                starting_balance = current_data.get('starting_balance', 1000.0)
                
                new_balance = current_balance + amount_change
                
                # Update transaction
                transaction.update(system_ref, {
                    'hsf_balance': new_balance,
                    'last_updated': datetime.now(timezone.utc),
                    'last_trade_id': trade_id
                })
                
                # Log balance change
                if trade_id:
                    balance_log_ref = self.db.collection('balance_logs').document()
                    transaction.set(balance_log_ref, {
                        'timestamp': datetime.now(timezone.utc),
                        'trade_id': trade_id,
                        'amount_change': amount_change,
                        'new_balance': new_balance,
                        'starting_balance': starting_balance
                    })
                
                return new_balance
            
            # Execute transaction
            transaction = self.db.transaction()
            final_balance = update_in_transaction(transaction, system_ref)
            logger.info(f"HSF Balance updated: {amount_change:+.2f} = {final_balance:.2f}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to update HSF balance: {str(e)}")
            self.log_incident('firebase', 'critical', 
                            f'Balance update failed: {str(e)}', {'amount': amount_change})
            return False

if __name__ == "__main__":
    # Test initialization
    logging.basicConfig(level=logging.INFO)
    fm = FirebaseManager()
    print("Firebase setup complete")