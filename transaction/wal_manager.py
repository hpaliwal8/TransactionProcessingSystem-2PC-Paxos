import threading
import time
import os
from typing import Dict, List, Optional, Any
from collections import defaultdict
import json


class WALEntry:

    def __init__(self, transaction_id: str, account_ids: List[int],
                 before_state: Dict[int, int]):
        self.transaction_id = transaction_id
        self.account_ids = account_ids
        self.before_state = before_state
        self.created_at = time.time()

    def to_dict(self) -> Dict:
        """Convert to dictionary for serialization."""
        return {
            'transaction_id': self.transaction_id,
            'account_ids': self.account_ids,
            'before_state': self.before_state,
            'created_at': self.created_at
        }

    @staticmethod
    def from_dict(data: Dict) -> 'WALEntry':
        """Create WALEntry from dictionary."""
        entry = WALEntry(
            transaction_id=data['transaction_id'],
            account_ids=data['account_ids'],
            before_state=data['before_state']
        )
        entry.created_at = data.get('created_at', time.time())
        return entry


class WALManager:
    def __init__(self, data_dir=None):
        self.wal_entries: Dict[str, WALEntry] = {}  # txn_id -> WALEntry
        self.lock = threading.Lock()
        self.data_dir = data_dir
        self.wal_file = None
        if data_dir:
            os.makedirs(data_dir, exist_ok=True)
            self.wal_file = os.path.join(data_dir, "wal.json")
            # Load existing WAL entries on startup
            self._load_from_disk()
        self.stats = {
            'total_logged': 0,
            'total_committed': 0,
            'total_rolled_back': 0,
            'entries_cleaned': 0
        }

    def log_before_state(self, transaction_id: str, account_ids: List[int],
                        before_state: Dict[int, int]):
        with self.lock:
            entry = WALEntry(transaction_id, account_ids, before_state)
            self.wal_entries[transaction_id] = entry
            self.stats['total_logged'] += 1

            # Persist to disk
            if self.wal_file:
                self._persist_to_disk()

    def rollback(self, transaction_id: str, state_store) -> bool:
        with self.lock:
            if transaction_id not in self.wal_entries:
                return False

            entry = self.wal_entries[transaction_id]

            # Restore account balances to before-state
            for account_id, balance in entry.before_state.items():
                try:
                    state_store.update_balance(account_id, balance)
                except Exception as e:
                    print(f"Error rolling back account {account_id}: {e}")

            self.stats['total_rolled_back'] += 1
            return True

    def commit(self, transaction_id: str):
        with self.lock:
            if transaction_id in self.wal_entries:
                del self.wal_entries[transaction_id]
                self.stats['total_committed'] += 1

                # Update persistent storage
                if self.wal_file:
                    self._persist_to_disk()

    def has_entry(self, transaction_id: str) -> bool:
        with self.lock:
            return transaction_id in self.wal_entries

    def get_entry(self, transaction_id: str) -> Optional[WALEntry]:
        with self.lock:
            return self.wal_entries.get(transaction_id)

    def get_all_entries(self) -> Dict[str, WALEntry]:
        with self.lock:
            return self.wal_entries.copy()

    def cleanup_old_entries(self, max_age_seconds: int = 3600):
        current_time = time.time()
        with self.lock:
            to_delete = []
            for txn_id, entry in self.wal_entries.items():
                if current_time - entry.created_at > max_age_seconds:
                    to_delete.append(txn_id)

            for txn_id in to_delete:
                del self.wal_entries[txn_id]
                if self.state_store:
                    try:
                        self.state_store.delete_wal_entry(txn_id)
                    except:
                        pass

            self.stats['entries_cleaned'] += len(to_delete)
            return len(to_delete)

    def get_stats(self) -> Dict:
        with self.lock:
            return {
                **self.stats,
                'current_entries': len(self.wal_entries)
            }

    def clear_all(self):
        with self.lock:
            self.wal_entries.clear()

    def export_wal(self) -> str:
        with self.lock:
            entries_dict = {
                txn_id: entry.to_dict()
                for txn_id, entry in self.wal_entries.items()
            }
            return json.dumps(entries_dict, indent=2)

    def import_wal(self, json_str: str):
        with self.lock:
            entries_dict = json.loads(json_str)
            for txn_id, entry_data in entries_dict.items():
                self.wal_entries[txn_id] = WALEntry.from_dict(entry_data)

    def _persist_to_disk(self):
        try:
            entries_dict = {
                txn_id: entry.to_dict()
                for txn_id, entry in self.wal_entries.items()
            }
            with open(self.wal_file, 'w') as f:
                json.dump(entries_dict, f, indent=2)
        except Exception as e:
            print(f"Error persisting WAL to disk: {e}")

    def _load_from_disk(self):
        if not os.path.exists(self.wal_file):
            return

        try:
            with open(self.wal_file, 'r') as f:
                entries_dict = json.load(f)
                for txn_id, entry_data in entries_dict.items():
                    self.wal_entries[txn_id] = WALEntry.from_dict(entry_data)
            print(f"Loaded {len(self.wal_entries)} WAL entries from disk")
        except Exception as e:
            print(f"Error loading WAL from disk: {e}")

    def __str__(self):
        """String representation for debugging."""
        with self.lock:
            return f"WALManager(entries={len(self.wal_entries)})"


# Example usage
if __name__ == '__main__':
    # Mock state store for testing
    class MockStateStore:
        def __init__(self):
            self.balances = {10: 100, 20: 200, 30: 300}

        def get_balance(self, account_id):
            return self.balances.get(account_id, 0)

        def update_balance(self, account_id, balance):
            self.balances[account_id] = balance

        def save_wal_entry(self, txn_id, account_ids, before_state):
            pass  # Mock implementation

        def delete_wal_entry(self, txn_id):
            pass  # Mock implementation

    print("Testing WAL Manager...")

    # Create WAL manager and mock store
    wal_mgr = WALManager()
    store = MockStateStore()

    print(f"\nInitial balances: {store.balances}")

    # Transaction 1: Transfer 50 from account 10 to account 20
    txn1 = "txn_001"

    # Log before-state
    before_state = {
        10: store.get_balance(10),
        20: store.get_balance(20)
    }
    wal_mgr.log_before_state(txn1, [10, 20], before_state)
    print(f"\nLogged WAL for {txn1}: {before_state}")

    # Execute transaction
    store.update_balance(10, store.get_balance(10) - 50)
    store.update_balance(20, store.get_balance(20) + 50)
    print(f"After execution: {store.balances}")

    # Simulate abort - rollback using WAL
    print(f"\nRolling back {txn1}...")
    wal_mgr.rollback(txn1, store)
    print(f"After rollback: {store.balances}")

    # Transaction 2: Successful commit
    txn2 = "txn_002"
    before_state = {
        10: store.get_balance(10),
        30: store.get_balance(30)
    }
    wal_mgr.log_before_state(txn2, [10, 30], before_state)

    store.update_balance(10, store.get_balance(10) - 30)
    store.update_balance(30, store.get_balance(30) + 30)
    print(f"\nAfter {txn2} execution: {store.balances}")

    # Commit - remove WAL entry
    wal_mgr.commit(txn2)
    print(f"Committed {txn2}, WAL entry removed")

    # Print statistics
    print(f"\nWAL Manager Statistics:")
    stats = wal_mgr.get_stats()
    for key, value in stats.items():
        print(f"  {key}: {value}")
