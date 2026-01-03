from typing import Tuple


class TwoPhaseCommitParticipant:

    def __init__(self, node, cluster_config):
        self.node = node
        self.cluster_config = cluster_config
        self.prepared_transactions = {}  # txn_id -> transaction state

    def handle_prepare(self, txn_id: str, sender_id: int, receiver_id: int,
                      amount: int) -> Tuple[bool, str]:
        # Only CHECK if receiver is locked by ANOTHER transaction
        # DO NOT acquire locks here - that happens during Paxos execution
        # This ensures leader and backups have consistent lock state
        if self.node.lock_manager.is_locked(receiver_id):
            lock_holder = self.node.lock_manager.get_lock_holder(receiver_id)
            # If the same txn_id already holds the lock (e.g., re-entrancy), allow it
            if lock_holder == txn_id:
                self.node.log(f"[PREPARE] Participant PREPARE for {txn_id}: "
                             f"receiver {receiver_id} already locked by THIS transaction")
            else:
                # Receiver is locked by another transaction - must ABORT
                self.node.log(f"[ABORT] Participant PREPARE for {txn_id}: "
                             f"receiver account {receiver_id} is locked by {lock_holder}")

                # Store transaction state for abort tracking
                self.prepared_transactions[txn_id] = {
                    'sender_id': sender_id,
                    'receiver_id': receiver_id,
                    'amount': amount,
                    'prepared': False,
                    'abort_reason': 'RECEIVER_LOCKED'
                }

                # MUST return abort - coordinator is waiting for response
                return False, "RECEIVER_LOCKED"

        self.node.log(f"[PREPARE] Participant pre-check passed for {txn_id} "
                     f"(sender={sender_id}, receiver={receiver_id}, amount={amount}), "
                     f"receiver {receiver_id} not locked by another transaction")

        self.prepared_transactions[txn_id] = {
            'sender_id': sender_id,
            'receiver_id': receiver_id,
            'amount': amount,
            'prepared': True
        }

        return True, "PREPARED"

    def handle_commit(self, txn_id: str) -> Tuple[bool, str]:
        if txn_id not in self.prepared_transactions:
            return False, "Transaction not prepared"

        txn_state = self.prepared_transactions[txn_id]

        # Mark transaction as committed (tracking only)
        txn_state['committed'] = True

        return True, "COMMITTED"

    def handle_abort(self, txn_id: str) -> Tuple[bool, str]:
        if txn_id not in self.prepared_transactions:
            return False, "Transaction not prepared"

        txn_state = self.prepared_transactions[txn_id]

        # Mark transaction as aborted (tracking only)
        txn_state['aborted'] = True
        del self.prepared_transactions[txn_id]

        return True, "ABORTED"

    def get_prepared_transaction(self, txn_id: str):
        """Get prepared transaction state."""
        return self.prepared_transactions.get(txn_id)


# Example usage structure
if __name__ == '__main__':
    print("2PC Participant - Skeleton created")
    print("This module will be integrated with PaxosNode for cross-shard transactions")
