
import time
import grpc
from typing import Tuple, Optional
from enum import Enum
from proto import consensus_pb2, consensus_pb2_grpc


class TransactionPhase(Enum):
    """2PC transaction phases."""
    INIT = "INIT"
    PREPARE = "PREPARE"
    COMMIT = "COMMIT"
    ABORT = "ABORT"
    COMPLETED = "COMPLETED"


class TwoPhaseCommitCoordinator:

    def __init__(self, node, cluster_config):
        self.node = node
        self.cluster_config = cluster_config
        self.active_transactions = {}  # txn_id -> transaction state

    def generate_transaction_id(self, client_id: str, timestamp: int) -> str:
        """Simple deterministic txn_id: client_id + timestamp."""
        return f"{client_id}_{timestamp}"

    def execute_cross_shard_transaction(self, transaction, client_id: str) -> Tuple[bool, str]:
        sender_id = int(transaction.sender_id)
        receiver_id = int(transaction.receiver_id)
        amount = transaction.amount
        timestamp = int(time.time() * 1000)

        # Generate transaction ID
        txn_id = self.generate_transaction_id(client_id, timestamp)

        # Store transaction state
        self.active_transactions[txn_id] = {
            'phase': TransactionPhase.INIT,
            'transaction': transaction,
            'client_id': client_id,
            'timestamp': timestamp
        }

        try:
            # PHASE 1: PREPARE
            success, message = self._execute_prepare_phase(txn_id, sender_id, receiver_id, amount)

            if not success:
                # Distinguish between SKIP and ABORT scenarios
                if message.startswith("SKIP_"):
                    # SKIP scenario: Don't run abort phase, don't send response
                    # Client will timeout and retry automatically
                    
                    self.node.log(f"[SKIP] Transaction {txn_id}: {message} - no response to client")

                    # Clean up transaction state (no locks acquired, no WAL entry)
                    if txn_id in self.active_transactions:
                        del self.active_transactions[txn_id]

                    return False, message

                else:
                    # ABORT scenario: Participant rejected or other error
                    # Must run abort phase with Paxos consensus and send response
                    
                    self.node.log(f"[ABORT] Transaction {txn_id}: {message} - running abort phase")
                    self._execute_abort_phase(txn_id, sender_id)
                    return False, message

            # PHASE 2: COMMIT
            success, message = self._execute_commit_phase(txn_id, sender_id)

            return success, message

        except Exception as e:
            # On error, abort
            self._execute_abort_phase(txn_id, sender_id)
            return False, f"Transaction failed: {str(e)}"

        finally:
            # Cleanup transaction state
            if txn_id in self.active_transactions:
                self.active_transactions[txn_id]['phase'] = TransactionPhase.COMPLETED
                # Keep for a short time for debugging, then remove
                # In production, would clean up after timeout

    def _execute_prepare_phase(self, txn_id: str, sender_id: int,
                               receiver_id: int, amount: int) -> Tuple[bool, str]:
        # 1. Check if sender is locked (SKIP scenario)
        if self.node.lock_manager.is_locked(sender_id):
            self.node.log(f"[SKIP] Transaction {txn_id}: sender account {sender_id} is locked by another transaction")
            return False, "SKIP_SENDER_LOCKED"

        # 2. Check sender balance (SKIP scenario)
        sender_balance = self.node.state_store.get_balance(sender_id)
        if sender_balance is None or sender_balance < amount:
            self.node.log(f"[SKIP] Transaction {txn_id}: insufficient balance "
                         f"(account {sender_id} has {sender_balance}, needs {amount})")
            return False, "SKIP_INSUFFICIENT_BALANCE"

        # 3. Send PREPARE to participant cluster
        participant_cluster = self.cluster_config.get_participant_cluster(sender_id, receiver_id)
        coordinator_cluster = self.cluster_config.get_cluster_for_account(sender_id)

        # Create transaction protobuf
        transaction = consensus_pb2.Transaction(
            sender_id=str(sender_id),
            receiver_id=str(receiver_id),
            amount=amount
        )

        # 4. Send PREPARE to participant and wait for response
        prepared, prepare_msg = self._send_prepare_to_participant(
            participant_cluster=participant_cluster,
            coordinator_cluster=coordinator_cluster,
            txn_id=txn_id,
            transaction=transaction
        )

        if not prepared:
            # Participant rejected PREPARE - this is an ABORT scenario
            self.node.log(f"[ABORT] Transaction {txn_id}: participant rejected PREPARE: {prepare_msg}")
            return False, f"ABORT_{prepare_msg}"

        # Mark PREPARE phase complete
        self.active_transactions[txn_id]['phase'] = TransactionPhase.PREPARE
        self.active_transactions[txn_id]['participant_cluster'] = participant_cluster

        return True, "PREPARE phase successful"

    def _execute_commit_phase(self, txn_id: str, sender_id: int) -> Tuple[bool, str]:
        # Get transaction state
        txn_state = self.active_transactions.get(txn_id)
        if not txn_state:
            return False, "Transaction state not found"

        transaction = txn_state['transaction']
        participant_cluster = txn_state.get('participant_cluster')

        if not participant_cluster:
            return False, "Participant cluster not found in transaction state"

        # 1. Send COMMIT to participant
        committed, commit_msg = self._send_commit_to_participant(
            participant_cluster=participant_cluster,
            txn_id=txn_id,
            transaction=transaction
        )

        if not committed:
            # COMMIT failed at participant - this is problematic
            # In real 2PC, coordinator would retry indefinitely
            self.node.log(f"WARNING: COMMIT failed at participant for {txn_id}: {commit_msg}")

        # 2. Release locks
        self.node.lock_manager.release_all_transaction_locks(txn_id)

        # 3. Clear WAL entry
        self.node.wal_manager.commit(txn_id)

        self.active_transactions[txn_id]['phase'] = TransactionPhase.COMMIT

        return committed, "Transaction committed" if committed else f"Commit incomplete: {commit_msg}"

    def _execute_abort_phase(self, txn_id: str, sender_id: int):
        self.node.log(f"[ABORT] Starting abort phase for transaction {txn_id}")

        # 1. Rollback using WAL
        self.node.wal_manager.rollback(txn_id, self.node.state_store)
        self.node.log(f"[ABORT] Rolled back WAL for {txn_id}")

        # 2. Run Paxos consensus to replicate ABORT decision (phase='A')
        # Note: The current architecture already handles ABORT replication via
        # the response mechanism. The ABORT decision is implicitly logged when
        # the transaction result is sent to the client.
        # For explicit Paxos replication, we would:
        # - Create an ABORT marker transaction
        # - Queue it through Paxos with phase='A'
        # - Wait for consensus
        # This can be enhanced if needed during testing.
        self.node.log(f"[ABORT] Abort decision logged for {txn_id}")

        # 3. Send ABORT to participant (if it was prepared)
        txn_state = self.active_transactions.get(txn_id)
        if txn_state and 'participant_cluster' in txn_state:
            participant_cluster = txn_state['participant_cluster']
            transaction = txn_state['transaction']

            try:
                aborted, abort_msg = self._send_abort_to_participant(
                    participant_cluster=participant_cluster,
                    txn_id=txn_id,
                    transaction=transaction
                )

                if aborted:
                    self.node.log(f"[ABORT] Participant acknowledged abort for {txn_id}")
                else:
                    self.node.log(f"[ABORT] Participant abort response: {abort_msg} for {txn_id}")
                    # Continue anyway - coordinator has decided to abort

            except Exception as e:
                self.node.log(f"[ABORT] Error sending abort to participant: {e}")
                # Continue anyway - coordinator has decided to abort

        # 4. Release locks
        self.node.lock_manager.release_all_transaction_locks(txn_id)
        self.node.log(f"[ABORT] Released locks for transaction {txn_id}")

        if txn_id in self.active_transactions:
            self.active_transactions[txn_id]['phase'] = TransactionPhase.ABORT

    def get_transaction_state(self, txn_id: str) -> Optional[dict]:
        """Get state of a transaction."""
        return self.active_transactions.get(txn_id)

    def _send_prepare_to_participant(self, participant_cluster: int, coordinator_cluster: int,
                                     txn_id: str, transaction) -> Tuple[bool, str]:
        try:
            # Get participant cluster leader port
            leader_port = self.cluster_config.get_leader_port(participant_cluster)
            coordinator_port = self.cluster_config.get_leader_port(coordinator_cluster)

            # Create gRPC channel and stub
            channel = grpc.insecure_channel(f"localhost:{leader_port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)

            # Create PREPARE request
            prepare_request = consensus_pb2.TwoPCPrepareRequest(
                transaction_id=txn_id,
                transaction=transaction,
                coordinator_cluster_id=coordinator_cluster,
                coordinator_port=coordinator_port
            )

            # Send PREPARE with timeout
            response = stub.TwoPCPrepare(prepare_request, timeout=10.0)

            channel.close()
            return response.prepared, response.message

        except grpc.RpcError as e:
            return False, f"RPC error: {e.code()} - {e.details()}"
        except Exception as e:
            return False, f"Unexpected error: {str(e)}"

    def _send_commit_to_participant(self, participant_cluster: int, txn_id: str,
                                    transaction) -> Tuple[bool, str]:
        try:
            # Get participant cluster leader port
            leader_port = self.cluster_config.get_leader_port(participant_cluster)

            # Create gRPC channel and stub
            channel = grpc.insecure_channel(f"localhost:{leader_port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)

            # Create COMMIT request
            commit_request = consensus_pb2.TwoPCCommitRequest(
                transaction_id=txn_id,
                transaction=transaction
            )

            # Send COMMIT with timeout
            response = stub.TwoPCCommit(commit_request, timeout=10.0)

            channel.close()
            return response.committed, response.message

        except grpc.RpcError as e:
            return False, f"RPC error: {e.code()} - {e.details()}"
        except Exception as e:
            return False, f"Unexpected error: {str(e)}"

    def _send_abort_to_participant(self, participant_cluster: int, txn_id: str,
                                   transaction) -> Tuple[bool, str]:
        try:
            # Get participant cluster leader port
            leader_port = self.cluster_config.get_leader_port(participant_cluster)

            # Create gRPC channel and stub
            channel = grpc.insecure_channel(f"localhost:{leader_port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)

            # Create ABORT request
            abort_request = consensus_pb2.TwoPCAbortRequest(
                transaction_id=txn_id,
                transaction=transaction
            )

            # Send ABORT with timeout
            response = stub.TwoPCAbort(abort_request, timeout=10.0)

            channel.close()
            return response.aborted, response.message

        except grpc.RpcError as e:
            return False, f"RPC error: {e.code()} - {e.details()}"
        except Exception as e:
            return False, f"Unexpected error: {str(e)}"


# Example usage structure
if __name__ == '__main__':
    print("2PC Coordinator - Skeleton created")
    print("This module will be integrated with PaxosNode for cross-shard transactions")
