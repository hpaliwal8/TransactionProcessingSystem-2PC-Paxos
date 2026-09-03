import threading
import time
import os
from typing import Dict, List, Optional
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
    """Before-state log used to undo a transaction on 2PC abort.

    Persistence is an append-only JSON-lines file (`wal.jsonl`): a "begin" record
    when a before-state is captured and an "end" record when the transaction commits
    or is rolled back. Rewriting the whole file on every change cost two file
    rewrites per executed entry.
    """

    def __init__(self, data_dir=None):
        self.wal_entries: Dict[str, WALEntry] = {}  # txn_id -> WALEntry
        self.lock = threading.Lock()
        self.data_dir = data_dir
        self.wal_file = None
        self._fh = None
        self.stats = {
            'total_logged': 0,
            'total_committed': 0,
            'total_rolled_back': 0,
            'entries_cleaned': 0
        }
        if data_dir:
            os.makedirs(data_dir, exist_ok=True)
            self.wal_file = os.path.join(data_dir, "wal.jsonl")
            # Load existing WAL entries on startup, then keep the file open for appends
            self._load_from_disk()
            self._fh = open(self.wal_file, "a", buffering=1 << 16)

    def log_before_state(self, transaction_id: str, account_ids: List[int],
                        before_state: Dict[int, int]):
        with self.lock:
            entry = WALEntry(transaction_id, account_ids, before_state)
            self.wal_entries[transaction_id] = entry
            self.stats['total_logged'] += 1
            self._append({'op': 'begin', **entry.to_dict()})

    def rollback(self, transaction_id: str, state_store=None, apply=None) -> bool:
        """Restore the recorded before-state of a transaction and drop its entry.

        `apply(account_id, balance)` is used when provided; otherwise the state
        store's update_balance is called directly. A coroutine returned by
        update_balance is an error (an async store must go through `apply`), never a
        silent no-op. Returns False when no WAL entry exists for the transaction.
        """
        with self.lock:
            entry = self.wal_entries.pop(transaction_id, None)
            if entry is None:
                return False
            self.stats['total_rolled_back'] += 1
            self._append({'op': 'end', 'transaction_id': transaction_id, 'how': 'rollback'})

        # Apply outside the WAL lock: `apply` may block on the database.
        for account_id, balance in entry.before_state.items():
            try:
                if apply is not None:
                    apply(int(account_id), balance)
                elif state_store is not None:
                    result = state_store.update_balance(int(account_id), balance)
                    if hasattr(result, "__await__"):
                        result.close()
                        raise TypeError(
                            "update_balance returned a coroutine; pass apply= for async stores"
                        )
                else:
                    raise ValueError("rollback needs either state_store or apply")
            except Exception as e:
                print(f"Error rolling back account {account_id}: {e}")
        return True

    def commit(self, transaction_id: str):
        with self.lock:
            if transaction_id in self.wal_entries:
                del self.wal_entries[transaction_id]
                self.stats['total_committed'] += 1
                self._append({'op': 'end', 'transaction_id': transaction_id, 'how': 'commit'})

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
            to_delete = [
                txn_id for txn_id, entry in self.wal_entries.items()
                if current_time - entry.created_at > max_age_seconds
            ]
            for txn_id in to_delete:
                del self.wal_entries[txn_id]
                self._append({'op': 'end', 'transaction_id': txn_id, 'how': 'expired'})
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
            for txn_id in list(self.wal_entries):
                self._append({'op': 'end', 'transaction_id': txn_id, 'how': 'cleared'})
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
                self._append({'op': 'begin', **self.wal_entries[txn_id].to_dict()})

    def close(self):
        with self.lock:
            if self._fh is not None:
                try:
                    self._fh.flush()
                    self._fh.close()
                except Exception:
                    pass
                self._fh = None

    # ----- persistence -----

    def _append(self, record: Dict):
        """Append one record and flush it (caller holds the lock)."""
        if self._fh is None:
            return
        try:
            self._fh.write(json.dumps(record, default=str) + "\n")
            self._fh.flush()
        except Exception as e:
            print(f"Error appending to WAL: {e}")

    def _load_from_disk(self):
        """Rebuild the live entries from the begin/end records."""
        if not os.path.exists(self.wal_file):
            return
        try:
            with open(self.wal_file, 'r') as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    record = json.loads(line)
                    op = record.get('op')
                    if op == 'begin':
                        self.wal_entries[record['transaction_id']] = WALEntry.from_dict(record)
                    elif op == 'end':
                        self.wal_entries.pop(record.get('transaction_id'), None)
            print(f"Loaded {len(self.wal_entries)} live WAL entries from disk")
        except Exception as e:
            print(f"Error loading WAL from disk: {e}")

    def __str__(self):
        """String representation for debugging."""
        with self.lock:
            return f"WALManager(entries={len(self.wal_entries)})"


if __name__ == '__main__':
    class MockStateStore:
        def __init__(self):
            self.balances = {10: 100, 20: 200, 30: 300}

        def get_balance(self, account_id):
            return self.balances.get(account_id, 0)

        def update_balance(self, account_id, balance):
            self.balances[account_id] = balance

    print("Testing WAL Manager...")
    wal_mgr = WALManager()
    store = MockStateStore()
    wal_mgr.log_before_state("txn_001", [10, 20], {10: store.get_balance(10), 20: store.get_balance(20)})
    store.update_balance(10, 50)
    store.update_balance(20, 250)
    wal_mgr.rollback("txn_001", store)
    print(f"After rollback: {store.balances}")
    wal_mgr.log_before_state("txn_002", [10, 30], {10: 100, 30: 300})
    wal_mgr.commit("txn_002")
    print(wal_mgr.get_stats())
