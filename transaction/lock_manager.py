import threading
import time
import os
import json
from typing import List, Set, Optional, Dict
from collections import defaultdict


class LockManager:

    def __init__(self, data_dir=None, lock_timeout_sec=30):
        self.locks: Dict[int, tuple] = {}  # account_id -> (transaction_id, timestamp)
        self.transaction_locks: Dict[str, Set[int]] = defaultdict(set)  # txn_id -> set of locked accounts
        self.lock = threading.Lock()
        self.lock_timeout = lock_timeout_sec
        self.data_dir = data_dir
        self.lock_file = None
        if data_dir:
            os.makedirs(data_dir, exist_ok=True)
            self.lock_file = os.path.join(data_dir, "locks.json")
        self.lock_stats = {
            'total_locks_acquired': 0,
            'total_locks_released': 0,
            'lock_conflicts': 0,
            'timeouts': 0,
            'stale_locks_broken': 0
        }

    def try_acquire_locks(self, account_ids: List[int], transaction_id: str,
                          timeout_ms: int = 5000) -> bool:
        if not account_ids:
            return True

        # Sort account IDs to prevent deadlock
        sorted_accounts = sorted(account_ids)

        start_time = time.time()
        timeout_sec = timeout_ms / 1000.0

        with self.lock:
            current_time = time.time()

            # Check for stale locks and break them (node failure recovery)
            for account_id in sorted_accounts:
                if account_id in self.locks:
                    existing_txn, lock_timestamp = self.locks[account_id]
                    lock_age = current_time - lock_timestamp

                    # Break stale locks (held for too long - likely from crashed node)
                    if lock_age > self.lock_timeout:
                        print(f"[LOCK TIMEOUT] Breaking stale lock on account {account_id} "
                              f"held by {existing_txn} for {lock_age:.1f}s (timeout={self.lock_timeout}s)")
                        del self.locks[account_id]
                        if existing_txn in self.transaction_locks:
                            self.transaction_locks[existing_txn].discard(account_id)
                        self.lock_stats['stale_locks_broken'] += 1
                        continue

                    # If same transaction already holds the lock, it's okay
                    if existing_txn != transaction_id:
                        self.lock_stats['lock_conflicts'] += 1
                        return False

            # All accounts are available, acquire locks with current timestamp
            for account_id in sorted_accounts:
                self.locks[account_id] = (transaction_id, current_time)
                self.transaction_locks[transaction_id].add(account_id)

            self.lock_stats['total_locks_acquired'] += len(sorted_accounts)

            # Persist lock state to disk
            if self.lock_file:
                self._persist_locks()

            return True

    def force_acquire_locks(self, account_ids: List[int], transaction_id: str) -> bool:
        """Acquire locks, evicting any other holder.

        Used by replicas applying the committed order: the leader already serialized
        these accounts at ACCEPT time, so a conflicting local lock can only be stale.
        """
        if not account_ids:
            return True
        with self.lock:
            now = time.time()
            for account_id in sorted(account_ids):
                existing = self.locks.get(account_id)
                if existing is not None and existing[0] != transaction_id:
                    holder = existing[0]
                    self.transaction_locks[holder].discard(account_id)
                    if not self.transaction_locks[holder]:
                        del self.transaction_locks[holder]
                    self.lock_stats['stale_locks_broken'] += 1
                self.locks[account_id] = (transaction_id, now)
                self.transaction_locks[transaction_id].add(account_id)
            self.lock_stats['total_locks_acquired'] += len(account_ids)
            if self.lock_file:
                self._persist_locks()
            return True

    def release_locks(self, account_ids: List[int], transaction_id: str):
        with self.lock:
            for account_id in account_ids:
                # Only release if this transaction holds the lock
                if account_id in self.locks:
                    existing_txn, _ = self.locks[account_id]  # Unpack tuple
                    if existing_txn == transaction_id:
                        del self.locks[account_id]
                        if transaction_id in self.transaction_locks:
                            self.transaction_locks[transaction_id].discard(account_id)

            # Clean up empty transaction entry
            if transaction_id in self.transaction_locks and not self.transaction_locks[transaction_id]:
                del self.transaction_locks[transaction_id]

            self.lock_stats['total_locks_released'] += len(account_ids)

    def release_all_transaction_locks(self, transaction_id: str):
        with self.lock:
            if transaction_id in self.transaction_locks:
                locked_accounts = list(self.transaction_locks[transaction_id])

                for account_id in locked_accounts:
                    if account_id in self.locks:
                        existing_txn, _ = self.locks[account_id]  # Unpack tuple
                        if existing_txn == transaction_id:
                            del self.locks[account_id]

                self.lock_stats['total_locks_released'] += len(locked_accounts)
                del self.transaction_locks[transaction_id]

                # Update persisted lock state
                if self.lock_file:
                    self._persist_locks()

    def is_locked(self, account_id: int) -> bool:
        with self.lock:
            return account_id in self.locks

    def is_locked_by(self, account_id: int, transaction_id: str) -> bool:
        with self.lock:
            if account_id in self.locks:
                txn_id, _ = self.locks[account_id]
                return txn_id == transaction_id
            return False

    def get_lock_holder(self, account_id: int) -> Optional[str]:
        with self.lock:
            if account_id in self.locks:
                txn_id, _ = self.locks[account_id]
                return txn_id
            return None

    def get_transaction_locks(self, transaction_id: str) -> Set[int]:
        with self.lock:
            return self.transaction_locks.get(transaction_id, set()).copy()

    def get_all_locks(self) -> Dict[int, str]:
        with self.lock:
            return self.locks.copy()

    def get_lock_count(self) -> int:
        with self.lock:
            return len(self.locks)

    def get_stats(self) -> Dict:
        with self.lock:
            return {
                **self.lock_stats,
                'current_locks': len(self.locks),
                'active_transactions': len(self.transaction_locks)
            }

    def clear_all_locks(self):
        with self.lock:
            self.locks.clear()
            self.transaction_locks.clear()

    def _persist_locks(self):
        if not self.lock_file:
            return

        try:
            # Convert locks dict to JSON-serializable format
            # locks is Dict[int, tuple] -> {account_id: (transaction_id, timestamp)}
            locks_dict = {str(account_id): txn_id for account_id, (txn_id, _) in self.locks.items()}

            with open(self.lock_file, 'w') as f:
                json.dump(locks_dict, f, indent=2)
        except Exception as e:
            print(f"Error persisting locks to disk: {e}")

    def __str__(self):
        """String representation for debugging."""
        with self.lock:
            return (f"LockManager(locks={len(self.locks)}, "
                   f"transactions={len(self.transaction_locks)})")


# Example usage
if __name__ == '__main__':
    lock_mgr = LockManager()

    # Test basic locking
    print("Testing Lock Manager...")

    # Transaction 1: Lock accounts 10 and 20
    txn1 = "txn_001"
    success = lock_mgr.try_acquire_locks([10, 20], txn1)
    print(f"Transaction {txn1} acquire [10, 20]: {success}")
    print(f"  Locks: {lock_mgr.get_all_locks()}")

    # Transaction 2: Try to lock account 10 (should fail - conflict)
    txn2 = "txn_002"
    success = lock_mgr.try_acquire_locks([10, 30], txn2)
    print(f"\nTransaction {txn2} acquire [10, 30]: {success}")
    print(f"  Lock holder for account 10: {lock_mgr.get_lock_holder(10)}")

    # Transaction 2: Lock account 30 (should succeed)
    success = lock_mgr.try_acquire_locks([30], txn2)
    print(f"\nTransaction {txn2} acquire [30]: {success}")
    print(f"  Locks: {lock_mgr.get_all_locks()}")

    # Release transaction 1 locks
    lock_mgr.release_all_transaction_locks(txn1)
    print(f"\nReleased all locks for {txn1}")
    print(f"  Locks: {lock_mgr.get_all_locks()}")

    # Now transaction 2 can acquire account 10
    success = lock_mgr.try_acquire_locks([10], txn2)
    print(f"\nTransaction {txn2} acquire [10]: {success}")
    print(f"  Locks: {lock_mgr.get_all_locks()}")

    # Print statistics
    print(f"\nLock Manager Statistics:")
    stats = lock_mgr.get_stats()
    for key, value in stats.items():
        print(f"  {key}: {value}")
