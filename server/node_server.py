import sys
import os

# Add parent directory to path for imports - MUST BE FIRST
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from queue import Queue, Empty as QueueEmpty
import random
import grpc
from concurrent import futures
import threading
import time
import json
import argparse
from datetime import datetime
from collections import defaultdict

# Import generated gRPC code
try:
    from proto import consensus_pb2
    from proto import consensus_pb2_grpc
except ImportError:
    print("Error: gRPC generated files not found.")
    print("Please ensure proto files are generated.")
    sys.exit(1)

# Import refactored components
from storage.postgres_store import PostgreSQLStateStore
from storage.postgres_store_async import AsyncPostgreSQLStateStore
from transaction.lock_manager import LockManager
from transaction.wal_manager import WALManager
from transaction.coordinator import TwoPhaseCommitCoordinator
from transaction.participant import TwoPhaseCommitParticipant
from consensus.checkpoint_manager import CheckpointManager
from config.cluster_config import ClusterConfig
from config import constants
CHECKPOINT_PERIOD = constants.DEFAULT_CHECKPOINT_PERIOD
from client.shard_router import ShardRouter

NOOP_CLIENT_ID = "__NOOP__"
NOOP_SENDER_ID = "__NOOP_SENDER__"
NOOP_RECEIVER_ID = "__NOOP_RECEIVER__"


class PaxosNodeData:
    """Enhanced Paxos node data with database and 2PC integration"""

    def __init__(self, node_id, port, cluster_id, checkpoint_period=CHECKPOINT_PERIOD,
                 enable_log_trimming=False, db_config=None):
        self.node_id = node_id
        self.port = port
        self.cluster_id = cluster_id
        self.is_active = True
        self.is_enabled = True

        # Checkpointing configuration
        self.checkpoint_period = checkpoint_period
        self.enable_log_trimming = enable_log_trimming
        self.commits_since_checkpoint = 0
        self.latest_checkpoint = None
        self.latest_checkpoint_seq = 0
        self.checkpoint_history = []

        # Paxos-specific state
        self.is_leader = False
        self.current_ballot = consensus_pb2.BallotNumber(
            term_id=0, node_id=int(node_id.split("_")[1])
        )
        self.promised_ballot = None
        self.promises_received = defaultdict(
            lambda: {"nodes": set(), "accept_tuples": [], "checkpoint_sequences": []}
        )
        self.accepts_received = {}
        self.accepted_proposals = {}  # seq_num -> (ballot, request, phase)
        self.committed_log = {}  # seq_num -> request
        self.next_sequence_number = 1
        self.last_executed_sequence = 0
        self.executed_sequences = set()
        self.placeholder_sequences = set()
        self.current_set_number = 0
        self.fail_hold_set = None
        self.leader_timeout = random.uniform(400, 700)  # t in ms
        self.last_leader_msg = time.time()
        self.election_cooldown = 0.4  # tp in seconds
        self.last_prepare_time = 0
        self.client_request_queue = Queue()  # Unsequenced client requests
        self.known_leader_port = None  # Track current leader
        self.pending_2pc_during_election = []  # 2PC requests queued during election
        self.processed_2pc_transactions = set()  # Track txn_ids to prevent duplicates

        # Causal consistency state (per-client ordering, isolated from linearizable)
        self.causal_client_seq = {}  # client_id -> int (highest committed causal seq for that client)
        self.causal_accepts_received = {}  # (client_id, timestamp) -> {ballot, nodes, message} (separate from linearizable)
        self.causal_committed_set = set()  # (client_id, timestamp) -> prevents duplicate commit broadcasts

        # Per-client pending queues for causal requests (used during no-leader periods)
        # Unlike linearizable's single queue, causal needs per-client queues to maintain ordering
        self.causal_pending_requests = {}  # client_id -> collections.deque of RequestMessage
        self.causal_pending_lock = threading.Lock()  # Brief lock for dict structure access only

        # Per-client locks for true parallelism - each client's queue has its own lock
        # This allows workers to process different clients' queues simultaneously
        self.causal_client_locks = {}  # client_id -> threading.Lock
        self.causal_locks_lock = threading.Lock()  # Protects causal_client_locks dict itself

        # Causal worker thread pool configuration
        # Multiple workers enable true parallelism across different clients
        # Client partitioning (hash-based) ensures per-client ordering is maintained
        self.causal_worker_count = 4  # Number of parallel causal queue workers

        # Eventual consistency state (fire-and-forget, no ordering guarantees)
        # Single shared queue - no per-client ordering needed
        self.eventual_pending_queue = Queue()  # Shared queue for all eventual requests
        self.eventual_worker_count = 4  # Number of parallel eventual queue workers

        # Client state management
        self.client_connections = {}  # client_id -> grpc_stub

        # Node connections
        self.peer_nodes = {}  # port -> grpc_stub
        self.other_node_ports = []

        # Track requests to avoid log spam
        self.pending_no_leader_requests = set()

        self.set_number_factor = 1_000_000

        # Failure state (LF-induced)
        self.is_failed = False

        # Leader election tracking
        self.deferred_prepare = None
        self.last_prepare_received = 0

        # Create node-specific data directory
        self.data_dir = f"node_data_{port}"
        os.makedirs(self.data_dir, exist_ok=True)

        # Node-specific files
        self.log_file = os.path.join(self.data_dir, f"paxos_node_{port}.log")
        self.state_file = os.path.join(self.data_dir, "paxos_state.json")
        self.request_log_file = os.path.join(self.data_dir, "request_log.json")
        self.checkpoint_file = os.path.join(self.data_dir, "checkpoint.json")

        self.request_log = []
        if os.path.exists(self.request_log_file):
            try:
                with open(self.request_log_file, "r") as f:
                    self.request_log = json.load(f)
            except Exception:
                self.request_log = []

        # Initialize database connection
        if db_config is None:
            db_name = ClusterConfig.get_database_name(cluster_id, node_id)
            db_config = {
                'host': 'localhost',
                'port': 5432,
                'database': db_name,
                'user': 'postgres',
                'password': 'postgres'
            }

        # Initialize async state store
        self.state_store = AsyncPostgreSQLStateStore(**db_config)
        # Initialize async connection pool with dedicated event loop
        import asyncio
        try:
            self.event_loop = asyncio.get_event_loop()
        except RuntimeError:
            self.event_loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self.event_loop)
        self.event_loop.run_until_complete(self.state_store.initialize())
        # Lock to serialize access to the event loop from multiple threads
        self._async_lock = threading.Lock()
        self.log(f"Connected to async database: {db_config['database']}")

        # Initialize transaction management components
        self.lock_manager = LockManager()
        self.wal_manager = WALManager(self.data_dir)

        # 2PC components
        self.coordinator = None
        # Initialize participant for receiver locking in 2PC PREPARE phase
        self.participant = TwoPhaseCommitParticipant(node=self, cluster_config=None)

        # Store cluster_id for later initialization
        self.stored_cluster_id = cluster_id

        # Skip the old initialization - we'll do it in StableLeaderPaxosNode.__init__
        # self.coordinator = TwoPhaseCommitCoordinator(
        #     cluster_id=cluster_id,
        #     state_store=self.state_store,
        #     lock_manager=self.lock_manager,
        #     wal_manager=self.wal_manager
        # )

        # self.participant = TwoPhaseCommitParticipant(
        #     cluster_id=cluster_id,
        #     state_store=self.state_store,
        #     lock_manager=self.lock_manager,
        #     wal_manager=self.wal_manager
        # )

        # Initialize checkpoint manager
        self.checkpoint_manager = CheckpointManager(
            node_data_dir=self.data_dir,
            checkpoint_period=checkpoint_period,
            enable_log_trimming=enable_log_trimming
        )

        # Initialize shard router
        self.shard_router = ShardRouter()

        # Transaction state (now using database instead of in-memory dict)
        self.processed_transactions = {}  # txn_key -> cached result

        # Unified 2PC state - single lookup table by txn_id (no queue)
        # Maps txn_id -> {phase, timer, request, participant_port, timestamp, ...}
        self.twopc_state = {}
        self.twopc_lock = threading.Lock()  # Thread-safe access to 2PC state
        self.twopc_executor = futures.ThreadPoolExecutor(max_workers=10)  # For async RPCs

        # Participant 2PC PREPARE verdict synchronization - wait for Paxos result before responding
        # Maps 2PC_PREPARE_{txn_id} -> {'event': threading.Event, 'verdict': str or None}
        self.pending_2pc_prepare_verdicts = {}
        self.pending_2pc_prepare_lock = threading.Lock()

        self.start_time = time.time()

    def get_cluster_size(self):
        """Get the total number of nodes in this cluster."""
        return len(self.other_node_ports) + 1  # peers + self

    def get_quorum(self):
        cluster_size = self.get_cluster_size()
        return cluster_size // 2

    def get_majority_size(self):
        cluster_size = self.get_cluster_size()
        return (cluster_size // 2) + 1

    def log(self, message):
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        log_entry = f"[{timestamp}] [{self.node_id}] {message}\n"

        with open(self.log_file, "a") as f:
            f.write(log_entry)

        print(f"[{self.node_id}] {message}")

    def save_state(self):
        state = {
            "node_id": self.node_id,
            "port": self.port,
            "cluster_id": self.cluster_id,
            "is_leader": self.is_leader,
            "current_ballot": {
                "term_id": self.current_ballot.term_id,
                "node_id": self.current_ballot.node_id,
            },
            "next_sequence_number": self.next_sequence_number,
            "last_executed_sequence": self.last_executed_sequence,
            "committed_log_count": len(self.committed_log),
            "last_update": time.time(),
        }

        try:
            with open(self.state_file, "w") as f:
                json.dump(state, f, indent=2)
        except Exception as e:
            self.log(f"Error saving state: {e}")

    def load_checkpoint(self):
        """Load checkpoint from checkpoint manager"""
        try:
            checkpoint = self.checkpoint_manager.load_latest_checkpoint()
            if checkpoint:
                self.latest_checkpoint_seq = checkpoint.get('sequence_number', 0)
                self.log(f"Loaded checkpoint at seq={self.latest_checkpoint_seq}")
                return checkpoint
        except Exception as e:
            self.log(f"Error loading checkpoint: {e}")
        return None

    async def can_execute_transaction(self, transaction):
        """Check if transaction can be executed (using database)"""
        try:
            sender_balance = await self.state_store.get_balance(transaction.sender_id)
            # If account doesn't exist, it will be initialized to 10
            if sender_balance is None:
                sender_balance = 10
            return sender_balance >= transaction.amount
        except Exception as e:
            self.log(f"Error checking transaction feasibility: {e}")
            return False

    async def execute_transaction(self, transaction, phase="", request=None):
        try:
            sender_id = int(transaction.sender_id)
            receiver_id = int(transaction.receiver_id)
            amount = transaction.amount

            # LOG: Transaction entry point
            self.log(f"[TRACE] execute_transaction called: {sender_id}->{receiver_id}:{amount}, phase='{phase}'")

            # Route based on phase
            if phase == "" or phase in ["causal", "eventual"]:
                # Normal intra-shard transaction or causal/eventual - execute directly
                self.log(f"[TRACE] Routing to INTRA-SHARD path for {sender_id}->{receiver_id} (phase='{phase}')")
                return await self._execute_intra_shard_transaction(sender_id, receiver_id, amount)

            elif phase in ["P", "C", "A"]:
                # 2PC transaction - determine if coordinator or participant
                sender_cluster = ClusterConfig.get_cluster_for_account(sender_id)
                receiver_cluster = ClusterConfig.get_cluster_for_account(receiver_id)
                my_cluster = ClusterConfig.get_cluster_for_port(self.port)

                self.log(f"[TRACE] 2PC routing: sender_cluster={sender_cluster}, receiver_cluster={receiver_cluster}, my_cluster={my_cluster}")

                if my_cluster == sender_cluster:
                    # This is the coordinator cluster
                    self.log(f"[TRACE] Routing to COORDINATOR path (phase {phase}) for {sender_id}->{receiver_id}")
                    return await self._execute_2pc_coordinator_phase(
                        phase, sender_id, receiver_id, amount, transaction, request
                    )
                elif my_cluster == receiver_cluster:
                    # This is the participant cluster
                    self.log(f"[TRACE] Routing to PARTICIPANT path (phase {phase}) for {sender_id}->{receiver_id}")
                    return await self._execute_2pc_participant_phase(
                        phase, sender_id, receiver_id, amount, transaction, request
                    )
                else:
                    self.log(f"ERROR: Node in cluster {my_cluster} received 2PC for {sender_id}->{receiver_id}")
                    return "failure"
            else:
                self.log(f"Unknown phase: {phase}")
                return "failure"

        except Exception as e:
            self.log(f"Error executing transaction: {e}")
            return "failure"

    def _run_async(self, coro):
        with self._async_lock:
            try:
                # Use the event loop that initialized the connection pool
                # This is critical for asyncpg connection pool to work correctly
                return self.event_loop.run_until_complete(coro)
            except Exception as e:
                self.log(f"Error in async runner: {e}")
                import traceback
                self.log(f"Traceback: {traceback.format_exc()}")
                return None

    def execute_transaction_sync(self, transaction, phase="", request=None):
        result = self._run_async(self.execute_transaction(transaction, phase, request))
        return result if result is not None else "failure"

    async def _execute_intra_shard_transaction(self, sender_id, receiver_id, amount):
        """Execute normal intra-shard transaction."""
        self.log(f"[TRACE] _execute_intra_shard_transaction: {sender_id}->{receiver_id}:{amount}")

        # Get sender balance, initialize to 10 if account doesn't exist
        sender_balance = await self.state_store.get_balance(sender_id)
        if sender_balance is None:
            await self.state_store.create_account(sender_id, 10)
            sender_balance = 10
            self.log(f"[TRACE] Created sender account {sender_id} with balance 10")

        # Check if sender has sufficient funds
        if sender_balance < amount:
            self.log(f"[TRACE] Intra-shard FAILED: insufficient balance for {sender_id} (has {sender_balance}, needs {amount})")
            return "failure"

        # Get receiver balance, initialize to 10 if account doesn't exist
        receiver_balance = await self.state_store.get_balance(receiver_id)
        if receiver_balance is None:
            await self.state_store.create_account(receiver_id, 10)
            receiver_balance = 10
            self.log(f"[TRACE] Created receiver account {receiver_id} with balance 10")

        # Update balances in database
        await self.state_store.update_balance(sender_id, sender_balance - amount)
        await self.state_store.update_balance(receiver_id, receiver_balance + amount)

        self.log(f"[TRACE] Intra-shard SUCCESS: Updated sender {sender_id}: {sender_balance}->{sender_balance - amount}, receiver {receiver_id}: {receiver_balance}->{receiver_balance + amount}")

        return "success"

    async def _execute_2pc_coordinator_phase(self, phase, sender_id, receiver_id, amount, transaction, request=None):
        try:
            self.log(f"[TRACE] _execute_2pc_coordinator_phase: phase={phase}, {sender_id}->{receiver_id}:{amount}")

            if phase == "P":  # PREPARE phase
                # SKIP CHECK: Check if sender is locked by a DIFFERENT transaction
                # Generate deterministic txn_id to check if THIS transaction holds the lock
                txn_id = None
                if request:
                    # Simple deterministic txn_id: client_id + timestamp
                    txn_id = f"{request.client_id}_{request.timestamp}"

                
                # coordinator cluster in the prepare phase (e.g., if the record is locked)"
                # But if THIS transaction holds the lock, allow it to proceed
                if self.lock_manager.is_locked(sender_id):
                    if txn_id and self.lock_manager.is_locked_by(sender_id, txn_id):
                        # This transaction holds the lock - OK to proceed
                        self.log(f"[TRACE] 2PC Coordinator PREPARE: sender {sender_id} locked by THIS transaction {txn_id}, proceeding")
                    else:
                        # Locked by a different transaction - SKIP
                        lock_holder = self.lock_manager.get_lock_holder(sender_id)
                        self.log(f"[SKIP] 2PC Coordinator PREPARE skipped: sender {sender_id} is locked by another transaction ({lock_holder})")
                        return "skip"

                # All replicas: Read sender balance (but DON'T deduct yet - that happens in COMMIT)
                # PREPARE phase only validates and locks, actual state change is in COMMIT
                self.log(f"[TRACE] Coordinator PREPARE: Reading sender {sender_id}")
                sender_balance = await self.state_store.get_balance(sender_id)
                if sender_balance is None or sender_balance < amount:
                    # INSUFFICIENT BALANCE: This is a FAILED transaction, not a skip
                    # Transaction has been executed and found to fail due to business logic
                    # Return failure so client receives proper response (don't retry)
                    self.log(f"[FAILED] 2PC Coordinator PREPARE failed: insufficient balance for {sender_id}->{receiver_id}:{amount} (has {sender_balance}, needs {amount})")
                    return "failure"

                # NOTE: We do NOT deduct from sender here. The deduction happens in COMMIT phase.
                # This ensures that if participant rejects PREPARE, no state change has occurred
                # on any replica (leader or backup), so no rollback is needed.
                self.log(f"[TRACE] Coordinator PREPARE: Validated sender {sender_id} has sufficient balance ({sender_balance} >= {amount})")

                # ACQUIRE LOCK on sender account A to prevent concurrent transactions
                # This lock will be released in COMMIT or ABORT phase
                if txn_id:
                    lock_acquired = self.lock_manager.try_acquire_locks([sender_id], txn_id, timeout_ms=100)
                    if lock_acquired:
                        self.log(f"[TRACE] Coordinator PREPARE: Locked sender {sender_id} for txn {txn_id}")
                    else:
                        # Failed to acquire lock (race condition with another txn)
                        self.log(f"[SKIP] Coordinator PREPARE: Failed to lock sender {sender_id} for txn {txn_id}")
                        return "skip"

                # LEADER ONLY: Send PREPARE to participant and WAIT for response
                # CRITICAL: Must wait before committing via Paxos!
                if self.is_leader:
                    try:
                        # Prepare task metadata
                        participant_cluster = ClusterConfig.get_participant_cluster(sender_id, receiver_id)
                        coordinator_cluster = ClusterConfig.get_cluster_for_account(sender_id)
                        participant_port = ClusterConfig.get_leader_port(participant_cluster)

                        # Create transaction protobuf
                        txn_proto = consensus_pb2.Transaction(
                            sender_id=str(sender_id),
                            receiver_id=str(receiver_id),
                            amount=amount
                        )

                        # Generate deterministic transaction ID using original request info
                        # Simple: client_id + timestamp (no hash needed)
                        if request and hasattr(request, 'client_id') and hasattr(request, 'timestamp'):
                            txn_id = f"{request.client_id}_{request.timestamp}"
                            self.log(f"[TRACE] Generated txn_id: {txn_id}")
                        else:
                            # Fallback (should not happen)
                            txn_id = f"fallback_{sender_id}_{receiver_id}_{amount}_{int(time.time()*1000)}"
                            self.log(f"[WARN] Generated fallback txn_id: {txn_id}")

                        # Create PREPARE request
                        prepare_request = consensus_pb2.TwoPCPrepareRequest(
                            transaction_id=txn_id,
                            transaction=txn_proto,
                            coordinator_cluster_id=coordinator_cluster,
                            coordinator_port=self.port
                        )

                        # Send PREPARE asynchronously (FIRE-AND-FORGET with timer)
                        # Timer will trigger ABORT on timeout, response callback will queue COMMIT on success
                        self.log(f"[2PC ASYNC] Sending PREPARE to participant {participant_port} (fire-and-forget)")
                        self._send_prepare_async(
                            participant_cluster, participant_port, prepare_request,
                            txn_id, txn_proto, timeout_seconds=5.0,
                            original_client_id=request.client_id if request else None,
                            original_timestamp=request.timestamp if request else None
                        )
                        # Don't wait for response - timer/callback will handle COMMIT or ABORT
                        # Return special verdict to defer client response until COMMIT/ABORT phase
                        self.log(f"[2PC ASYNC] PREPARE queued, deferring response to COMMIT/ABORT phase")

                    except Exception as e:
                        self.log(f"[2PC ERROR] Error queuing PREPARE: {e}")
                        return "aborted"

                # Return special verdict to indicate response should be deferred
                # Client will get response when COMMIT or ABORT phase completes
                return "2pc_pending"

            elif phase == "C":  # COMMIT phase
                # All replicas: NOW we deduct from sender (was deferred from PREPARE)
                # This ensures all replicas apply the same state change
                self.log(f"[TRACE] Coordinator COMMIT: Deducting {amount} from sender {sender_id}")
                sender_balance = await self.state_store.get_balance(sender_id)
                if sender_balance is not None and sender_balance >= amount:
                    new_balance = sender_balance - amount
                    await self.state_store.update_balance(sender_id, new_balance)
                    self.log(f"[TRACE] Coordinator COMMIT: Deducted {amount} from SENDER {sender_id}, {sender_balance}->{new_balance}")
                else:
                    # This shouldn't happen if PREPARE validated correctly
                    self.log(f"[WARN] Coordinator COMMIT: Insufficient balance for {sender_id} (has {sender_balance}, needs {amount})")

                self.log(f"2PC Coordinator COMMIT: Transaction committed for {sender_id}->{receiver_id}:{amount}")

                # Extract txn_id from client_id for lock release
                txn_id = None
                if request and hasattr(request, 'client_id') and request.client_id.startswith("2PC_COMMIT_"):
                    txn_id = request.client_id[len("2PC_COMMIT_"):]

                # RELEASE LOCK on sender account A (was acquired in PREPARE phase)
                if txn_id:
                    self.lock_manager.release_locks([sender_id], txn_id)
                    self.log(f"[TRACE] Coordinator COMMIT: Released lock on sender {sender_id} for txn {txn_id}")

                # LEADER ONLY: Queue task for 2PC worker to send COMMIT RPC with retries
                if self.is_leader:
                    try:
                        participant_cluster = ClusterConfig.get_participant_cluster(sender_id, receiver_id)
                        participant_port = ClusterConfig.get_leader_port(participant_cluster)

                        txn_proto = consensus_pb2.Transaction(
                            sender_id=str(sender_id),
                            receiver_id=str(receiver_id),
                            amount=amount
                        )

                        # Extract txn_id from client_id (format: 2PC_COMMIT_{txn_id})
                        # The txn_id was embedded when the COMMIT request was queued
                        if request and hasattr(request, 'client_id') and request.client_id.startswith("2PC_COMMIT_"):
                            txn_id = request.client_id[len("2PC_COMMIT_"):]
                            self.log(f"[TRACE] COMMIT phase: Extracted txn_id={txn_id} from client_id")
                        else:
                            # Fallback - should not happen
                            txn_id = f"fallback_commit_{sender_id}_{receiver_id}_{amount}_{int(time.time()*1000)}"
                            self.log(f"[WARN] COMMIT phase: Generated fallback txn_id (client_id={request.client_id if request else 'None'})")

                        # Direct fire COMMIT (NON-BLOCKING) - no queue
                        commit_request = consensus_pb2.TwoPCCommitRequest(
                            transaction_id=txn_id,
                            transaction=txn_proto
                        )
                        self._fire_commit_to_participant(
                            txn_id=txn_id,
                            participant_port=participant_port,
                            commit_request=commit_request
                        )
                        self.log(f"[ASYNC 2PC] Fired COMMIT for {sender_id}->{receiver_id} (txn_id={txn_id})")

                    except Exception as e:
                        self.log(f"2PC Coordinator: Error firing COMMIT: {e}")

                return "success"

            elif phase == "A":  # ABORT phase
                # No rollback needed - deduction is deferred to COMMIT phase
                # If we reach ABORT, PREPARE never deducted from sender, so nothing to rollback
                self.log(f"2PC Coordinator ABORT: Transaction aborted for {sender_id}->{receiver_id}:{amount} (no rollback needed)")

                # Extract txn_id from client_id for lock release
                txn_id = None
                if request and hasattr(request, 'client_id') and request.client_id.startswith("2PC_ABORT_"):
                    txn_id = request.client_id[len("2PC_ABORT_"):]

                # RELEASE LOCK on sender account A (was acquired in PREPARE phase)
                if txn_id:
                    self.lock_manager.release_locks([sender_id], txn_id)
                    self.log(f"[TRACE] Coordinator ABORT: Released lock on sender {sender_id} for txn {txn_id}")

                # LEADER ONLY: Direct fire ABORT RPC (no queue)
                if self.is_leader:
                    try:
                        participant_cluster = ClusterConfig.get_participant_cluster(sender_id, receiver_id)
                        participant_port = ClusterConfig.get_leader_port(participant_cluster)

                        txn_proto = consensus_pb2.Transaction(
                            sender_id=str(sender_id),
                            receiver_id=str(receiver_id),
                            amount=amount
                        )

                        # Extract txn_id from client_id (format: 2PC_ABORT_{txn_id})
                        # The txn_id was embedded when the ABORT request was queued
                        if request and hasattr(request, 'client_id') and request.client_id.startswith("2PC_ABORT_"):
                            txn_id = request.client_id[len("2PC_ABORT_"):]
                            self.log(f"[TRACE] ABORT phase: Extracted txn_id={txn_id} from client_id")
                        else:
                            # Fallback - should not happen
                            txn_id = f"fallback_abort_{sender_id}_{receiver_id}_{amount}_{int(time.time()*1000)}"
                            self.log(f"[WARN] ABORT phase: Generated fallback txn_id (client_id={request.client_id if request else 'None'})")

                        # Direct fire ABORT (NON-BLOCKING) - no queue
                        abort_request = consensus_pb2.TwoPCAbortRequest(
                            transaction_id=txn_id,
                            transaction=txn_proto
                        )
                        self._fire_abort_to_participant(
                            txn_id=txn_id,
                            participant_port=participant_port,
                            abort_request=abort_request
                        )
                        self.log(f"[ASYNC 2PC] Fired ABORT for {sender_id}->{receiver_id} (txn_id={txn_id})")

                    except Exception as e:
                        self.log(f"2PC Coordinator: Error firing ABORT: {e}")

                return "aborted"

            else:
                self.log(f"Unknown coordinator phase: {phase}")
                return "failure"

        except Exception as e:
            self.log(f"Error in coordinator phase {phase}: {e}")
            return "failure"

    async def _execute_2pc_participant_phase(self, phase, sender_id, receiver_id, amount, transaction, request=None):
        try:
            self.log(f"[TRACE] _execute_2pc_participant_phase: phase={phase}, {sender_id}->{receiver_id}:{amount}")

            if phase == "P":  # PREPARE phase
                # Extract txn_id from client_id (format: "2PC_PREPARE_{txn_id}")
                # This ensures leader and all backups use the SAME txn_id for locking
                txn_id = None
                if request and request.client_id.startswith("2PC_PREPARE_"):
                    txn_id = request.client_id[len("2PC_PREPARE_"):]
                    self.log(f"[TRACE] Participant PREPARE: extracted txn_id={txn_id} from client_id")

                # Try to acquire lock on receiver during Paxos execution
                # This ensures consistent lock state across leader and all backups
                if txn_id:
                    lock_acquired = self.lock_manager.try_acquire_locks([receiver_id], txn_id)
                    if not lock_acquired:
                        # Locked by a different transaction - ABORT
                        lock_holder = self.lock_manager.get_lock_holder(receiver_id)
                        self.log(f"[ABORT] 2PC Participant PREPARE: receiver {receiver_id} locked by another transaction ({lock_holder}), aborting")
                        return "aborted"
                    self.log(f"[LOCK] Participant PREPARE: acquired lock on receiver {receiver_id} for txn_id={txn_id}")
                else:
                    # Fallback: check if receiver is locked (shouldn't happen normally)
                    if self.lock_manager.is_locked(receiver_id):
                        lock_holder = self.lock_manager.get_lock_holder(receiver_id)
                        self.log(f"[ABORT] 2PC Participant PREPARE: receiver {receiver_id} locked by {lock_holder}, no txn_id available")
                        return "aborted"

                # All replicas: Add to receiver locally
                self.log(f"[TRACE] Participant PREPARE: Reading receiver {receiver_id}")
                receiver_balance = await self.state_store.get_balance(receiver_id)
                if receiver_balance is None:
                    # Account doesn't exist, initialize to 0
                    await self.state_store.create_account(receiver_id, 0)
                    receiver_balance = 0
                    self.log(f"[TRACE] Participant PREPARE: Created receiver {receiver_id} with balance 0")

                new_balance = receiver_balance + amount
                await self.state_store.update_balance(receiver_id, new_balance)
                self.log(f"[TRACE] Participant PREPARE: Added {amount} to RECEIVER {receiver_id}, {receiver_balance}->{new_balance}")
                self.log(f"2PC Participant PREPARE: Added {amount} to {receiver_id}, new balance={new_balance}")
                return "success"

            elif phase == "C":  # COMMIT phase
                # All replicas: Release locks and commit WAL (if managed per-replica)
                # Release the lock acquired during PREPARE phase
                # Extract txn_id from request (if available) for lock release
                if request and request.client_id.startswith("2PC_COMMIT_"):
                    txn_id = request.client_id[len("2PC_COMMIT_"):]
                    # The txn_id might be the original client_id, not the hash-based one
                    # Try to release using both possible formats
                    self.lock_manager.release_all_transaction_locks(txn_id)
                    self.log(f"[LOCK] Released participant lock for txn_id={txn_id}")

                self.log(f"[TRACE] Participant COMMIT: Transaction committed for {sender_id}->{receiver_id}:{amount}")
                self.log(f"2PC Participant COMMIT: Transaction committed for {sender_id}->{receiver_id}:{amount}")
                return "success"

            elif phase == "A":  # ABORT phase
                # Check if this transaction actually acquired locks during PREPARE
                # If no locks held, PREPARE failed before modifying state - skip rollback
                txn_id = None
                prepare_succeeded = False

                if request and request.client_id.startswith("2PC_ABORT_"):
                    txn_id = request.client_id[len("2PC_ABORT_"):]
                    # Check if this transaction holds the lock on receiver
                    # This indicates PREPARE succeeded and modified state
                    locks_held = self.lock_manager.get_transaction_locks(txn_id)
                    prepare_succeeded = receiver_id in locks_held

                    if prepare_succeeded:
                        self.lock_manager.release_all_transaction_locks(txn_id)
                        self.log(f"[LOCK] Released participant lock for txn_id={txn_id} (ABORT)")
                    else:
                        self.log(f"[TRACE] Participant ABORT: No lock held by txn_id={txn_id}, PREPARE failed before state change")

                # Only rollback if PREPARE succeeded (i.e., we actually added to receiver)
                if prepare_succeeded:
                    self.log(f"[TRACE] Participant ABORT: Reading receiver {receiver_id} for rollback")
                    receiver_balance = await self.state_store.get_balance(receiver_id)
                    if receiver_balance is not None and receiver_balance >= amount:
                        new_balance = receiver_balance - amount  # Subtract back the amount
                        await self.state_store.update_balance(receiver_id, new_balance)
                        self.log(f"[TRACE] Participant ABORT: Rolled back {amount} from RECEIVER {receiver_id}, {receiver_balance}->{new_balance}")
                        self.log(f"2PC Participant ABORT: Rolled back {amount} from {receiver_id}, new balance={new_balance}")
                    else:
                        self.log(f"[WARN] Participant ABORT: Receiver {receiver_id} not found or insufficient balance, cannot rollback")
                else:
                    self.log(f"2PC Participant ABORT: No rollback needed (PREPARE failed), txn_id={txn_id}")
                return "aborted"

            else:
                self.log(f"Unknown participant phase: {phase}")
                return "failure"

        except Exception as e:
            self.log(f"Error in participant phase {phase}: {e}")
            return "failure"

    def _reset_leader_timer(self):
        self.last_leader_msg = time.time()

    def get_current_leader_port(self):
        """Get the current known leader port for this cluster."""
        if self.is_leader:
            return self.port
        return self.known_leader_port

    def process_pending_2pc_requests(self):
        """Process any 2PC requests queued during election."""
        if self.pending_2pc_during_election:
            self.log(f"Processing {len(self.pending_2pc_during_election)} pending 2PC requests")
            while self.pending_2pc_during_election:
                paxos_request = self.pending_2pc_during_election.pop(0)
                self.client_request_queue.put(paxos_request)
            self.log("Finished processing pending 2PC requests")

    def _send_2pc_prepare_to_node(self, port, prepare_request):
        try:
            channel = grpc.insecure_channel(f"localhost:{port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)
            response = stub.TwoPCPrepare(prepare_request, timeout=0.5)
            channel.close()

            if response.prepared:
                self.log(f"Multicast: Got successful response from {port}")
                return (port, response)
            else:
                return (port, None)
        except Exception as e:
            self.log(f"Multicast: Failed to reach {port}: {e}")
            return (port, None)

    def _multicast_2pc_prepare(self, participant_cluster, prepare_request):
        participant_ports = ClusterConfig.get_cluster_ports(participant_cluster)
        self.log(f"Multicasting PREPARE to ports: {participant_ports} (concurrent)")

        # Send to all nodes concurrently using ThreadPoolExecutor
        with futures.ThreadPoolExecutor(max_workers=len(participant_ports)) as executor:
            # Submit all RPC calls
            future_to_port = {
                executor.submit(self._send_2pc_prepare_to_node, port, prepare_request): port
                for port in participant_ports
            }

            # Return the first successful response
            for future in futures.as_completed(future_to_port):
                port, response = future.result()
                if response is not None:
                    self.log(f"Multicast PREPARE: Using response from {port}")
                    return response

        # All nodes failed
        self.log("Multicast PREPARE: All participant nodes failed")
        return None

    def _send_2pc_commit_to_node(self, port, commit_request):
        try:
            channel = grpc.insecure_channel(f"localhost:{port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)
            response = stub.TwoPCCommit(commit_request, timeout=0.5)
            channel.close()

            if response.committed:
                self.log(f"Multicast: Got successful COMMIT response from {port}")
                return (port, response)
            else:
                return (port, None)
        except Exception as e:
            self.log(f"Multicast: Failed to reach {port} for COMMIT: {e}")
            return (port, None)

    def _multicast_2pc_commit(self, participant_cluster, commit_request):
        participant_ports = ClusterConfig.get_cluster_ports(participant_cluster)
        self.log(f"Multicasting COMMIT to ports: {participant_ports} (concurrent)")

        # Send to all nodes concurrently using ThreadPoolExecutor
        with futures.ThreadPoolExecutor(max_workers=len(participant_ports)) as executor:
            # Submit all RPC calls
            future_to_port = {
                executor.submit(self._send_2pc_commit_to_node, port, commit_request): port
                for port in participant_ports
            }

            # Return the first successful response
            for future in futures.as_completed(future_to_port):
                port, response = future.result()
                if response is not None:
                    self.log(f"Multicast COMMIT: Using response from {port}")
                    return response

        # All nodes failed
        self.log("Multicast COMMIT: All participant nodes failed")
        return None

    def _prepare_timeout_handler(self, txn_id, txn_proto):
        self.log(f"[TIMEOUT] PREPARE timeout for transaction {txn_id} - initiating ABORT")

        with self.twopc_lock:
            # Remove from unified 2PC state
            if txn_id in self.twopc_state:
                del self.twopc_state[txn_id]

        # Queue ABORT phase into Paxos to rollback sender's deduction
        abort_request = consensus_pb2.RequestMessage(
            client_id=f"2PC_ABORT_{txn_id}",
            transaction=txn_proto,
            timestamp=int(time.time() * 1000)
        )
        # Directly inject ABORT into leader processing (bypass queue)
        self.paxos_node._inject_2pc_request_directly(abort_request)
        self.log(f"[TIMEOUT] Directly injected ABORT for transaction {txn_id}")

    def _send_prepare_async(self, participant_cluster, participant_port, prepare_request,
                           txn_id, txn_proto, timeout_seconds=5.0,
                           original_client_id=None, original_timestamp=None):
        def send_rpc():
            """Worker function to send RPC and handle response."""
            try:
                # Try expected leader first
                try:
                    self.log(f"[ASYNC PREPARE] Sending to participant leader {participant_port}")
                    channel = grpc.insecure_channel(f"localhost:{participant_port}")
                    stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                    response = stub.TwoPCPrepare(prepare_request, timeout=3.0)
                    channel.close()
                    self.log(f"[ASYNC PREPARE] Received response from {participant_port}")

                    # If node is disabled/failed/not active, try multicast to other nodes
                    if response and not response.prepared and response.message in ["Node disabled", "Node failed", "Node not active"]:
                        self.log(f"[ASYNC PREPARE] Leader {participant_port} unavailable ({response.message}), multicasting to cluster {participant_cluster}")
                        response = self._multicast_2pc_prepare(participant_cluster, prepare_request)

                except Exception as timeout_error:
                    self.log(f"[ASYNC PREPARE] Timeout/error from {participant_port}: {timeout_error}")
                    # Try multicast to all participant nodes
                    self.log(f"[ASYNC PREPARE] Multicasting to cluster {participant_cluster}")
                    response = self._multicast_2pc_prepare(participant_cluster, prepare_request)

                # Cancel timer if response received
                with self.twopc_lock:
                    if txn_id in self.twopc_state:
                        timer = self.twopc_state[txn_id].get('timer')
                        if timer:
                            timer.cancel()
                        del self.twopc_state[txn_id]

                if response and response.prepared:
                    self.log(f"[ASYNC PREPARE] Participant PREPARED for {txn_id}")
                    # Queue COMMIT phase - MUST use 2PC txn_id for lock consistency
                    # Participant needs the txn_id to release locks acquired during PREPARE
                    commit_client_id = f"2PC_COMMIT_{txn_id}"
                    commit_request = consensus_pb2.RequestMessage(
                        client_id=commit_client_id,
                        transaction=txn_proto,
                        timestamp=original_timestamp if original_timestamp else int(time.time() * 1000)
                    )
                    # Directly inject COMMIT into leader processing (bypass queue)
                    self.paxos_node._inject_2pc_request_directly(commit_request)
                    self.log(f"[ASYNC PREPARE] Directly injected COMMIT for {txn_id} (client_id={commit_request.client_id})")
                    return (True, "PREPARED")
                else:
                    reject_msg = response.message if response else "No response from participant"

                    # Check if this is a temporary failure (should retry, then skip if exhausted)
                    if response and response.message.startswith("TEMPORARY:"):
                        # Retry logic for temporary failures (e.g., Election in progress)
                        max_temp_retries = 5
                        retry_delay = 0.3  # 300ms between retries

                        for retry_num in range(max_temp_retries):
                            self.log(f"[ASYNC PREPARE] Temporary failure (retry {retry_num+1}/{max_temp_retries}): {reject_msg}")
                            time.sleep(retry_delay)

                            try:
                                # Retry to the same port first
                                channel = grpc.insecure_channel(f"localhost:{participant_port}")
                                stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                                response = stub.TwoPCPrepare(prepare_request, timeout=2.0)
                                channel.close()

                                if response and response.prepared:
                                    self.log(f"[ASYNC PREPARE] Retry succeeded - Participant PREPARED for {txn_id}")
                                    # Cancel timer
                                    with self.twopc_lock:
                                        if txn_id in self.twopc_state:
                                            timer = self.twopc_state[txn_id].get('timer')
                                            if timer:
                                                timer.cancel()
                                            del self.twopc_state[txn_id]
                                    # Queue COMMIT
                                    commit_client_id = f"2PC_COMMIT_{txn_id}"
                                    commit_request = consensus_pb2.RequestMessage(
                                        client_id=commit_client_id,
                                        transaction=txn_proto,
                                        timestamp=original_timestamp if original_timestamp else int(time.time() * 1000)
                                    )
                                    # Directly inject COMMIT (bypass queue)
                                    self.paxos_node._inject_2pc_request_directly(commit_request)
                                    return (True, "PREPARED")
                                elif response and not response.message.startswith("TEMPORARY:"):
                                    # Permanent failure - stop retrying
                                    reject_msg = response.message
                                    break
                                else:
                                    reject_msg = response.message if response else "No response"
                            except Exception as retry_err:
                                self.log(f"[ASYNC PREPARE] Retry {retry_num+1} error: {retry_err}")
                                # Try multicast on last retry
                                if retry_num == max_temp_retries - 1:
                                    response = self._multicast_2pc_prepare(participant_cluster, prepare_request)
                                    if response and response.prepared:
                                        self.log(f"[ASYNC PREPARE] Multicast retry succeeded for {txn_id}")
                                        with self.twopc_lock:
                                            if txn_id in self.twopc_state:
                                                timer = self.twopc_state[txn_id].get('timer')
                                                if timer:
                                                    timer.cancel()
                                                del self.twopc_state[txn_id]
                                        commit_client_id = f"2PC_COMMIT_{txn_id}"
                                        commit_request = consensus_pb2.RequestMessage(
                                            client_id=commit_client_id,
                                            transaction=txn_proto,
                                            timestamp=original_timestamp if original_timestamp else int(time.time() * 1000)
                                        )
                                        # Directly inject COMMIT (bypass queue)
                                        self.paxos_node._inject_2pc_request_directly(commit_request)
                                        return (True, "PREPARED")

                        # All retries exhausted - abort
                        self.log(f"[ASYNC PREPARE] Temporary failure retries exhausted (SKIP): {reject_msg}")
                        abort_client_id = f"2PC_ABORT_{txn_id}"
                        abort_request = consensus_pb2.RequestMessage(
                            client_id=abort_client_id,
                            transaction=txn_proto,
                            timestamp=original_timestamp if original_timestamp else int(time.time() * 1000)
                        )
                        # Directly inject ABORT (bypass queue)
                        self.paxos_node._inject_2pc_request_directly(abort_request)
                        self.log(f"[ASYNC PREPARE] Directly injected ABORT for {txn_id} after retries exhausted")
                        return (False, f"SKIP_{reject_msg}")

                    self.log(f"[ASYNC PREPARE] Participant rejected PREPARE (ABORT): {reject_msg}")
                    # Queue ABORT for permanent failures - MUST use 2PC txn_id for lock consistency
                    abort_client_id = f"2PC_ABORT_{txn_id}"
                    abort_request = consensus_pb2.RequestMessage(
                        client_id=abort_client_id,
                        transaction=txn_proto,
                        timestamp=original_timestamp if original_timestamp else int(time.time() * 1000)
                    )
                    # Directly inject ABORT (bypass queue)
                    self.paxos_node._inject_2pc_request_directly(abort_request)
                    self.log(f"[ASYNC PREPARE] Directly injected ABORT for {txn_id} after rejection")
                    return (False, f"ABORT_{reject_msg}")

            except Exception as e:
                self.log(f"[ASYNC PREPARE] Error in send_rpc: {e}")
                # Don't cancel timer - let it fire to trigger ABORT
                return (False, f"ERROR_{str(e)}")

        # Arm timer BEFORE starting async RPC
        timer = threading.Timer(timeout_seconds, self._prepare_timeout_handler, args=[txn_id, txn_proto])
        timer.start()

        with self.twopc_lock:
            self.twopc_state[txn_id] = {
                'phase': 'PREPARE_SENT',
                'timer': timer,
                'request': prepare_request,
                'timestamp': time.time()
            }

        # Submit async RPC
        future = self.twopc_executor.submit(send_rpc)
        return future

    def _fire_commit_to_participant(self, txn_id: str, participant_port: int,
                                     commit_request, timeout_seconds: float = 3.0):
        def send_rpc():
            """Async RPC sender - fire and forget."""
            try:
                self.log(f"[2PC COMMIT] Sending to {participant_port} for {txn_id}")
                channel = grpc.insecure_channel(f"localhost:{participant_port}")
                stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                response = stub.TwoPCCommit(commit_request, timeout=2.0)
                channel.close()

                if response and response.committed:
                    self.log(f"[2PC COMMIT] ACKed for {txn_id}")
                    self._complete_2pc(txn_id, success=True, phase='COMMIT')
                    return True
                else:
                    self.log(f"[2PC COMMIT] No ACK from {participant_port}, timer will trigger ABORT")
                    return False

            except Exception as e:
                self.log(f"[2PC COMMIT] Error: {e}, timer will trigger ABORT")
                return False

        # Arm timer BEFORE submitting RPC
        timer = threading.Timer(
            timeout_seconds,
            self._on_commit_timeout,
            args=[txn_id]
        )

        # Register state in unified table
        with self.twopc_lock:
            self.twopc_state[txn_id] = {
                'phase': 'COMMIT_SENT',
                'timer': timer,
                'request': commit_request,
                'participant_port': participant_port,
                'timestamp': time.time()
            }

        timer.start()

        # Fire async RPC (single-shot)
        self.twopc_executor.submit(send_rpc)

    def _on_commit_timeout(self, txn_id: str):
        """Timer callback for COMMIT timeout - immediately ABORT (no retry)."""
        with self.twopc_lock:
            if txn_id not in self.twopc_state:
                # Already completed (ACK received before timeout)
                return
            state = self.twopc_state.pop(txn_id)

        # 2PC atomic commitment: COMMIT not ACKed, must ABORT
        self.log(f"[COMMIT TIMEOUT] No ACK for {txn_id}, falling back to ABORT")

        # Queue ABORT through Paxos to ensure consistency across replicas
        abort_client_id = f"2PC_ABORT_{txn_id}"
        abort_request = consensus_pb2.RequestMessage(
            client_id=abort_client_id,
            transaction=state['request'].transaction,
            timestamp=int(time.time() * 1000)
        )
        # Directly inject ABORT (bypass queue)
        self.paxos_node._inject_2pc_request_directly(abort_request)
        self.log(f"[COMMIT TIMEOUT] Directly injected ABORT for {txn_id}")

    def _fire_abort_to_participant(self, txn_id: str, participant_port: int,
                                   abort_request, timeout_seconds: float = 3.0):
        def send_rpc():
            """Async RPC sender - fire and forget."""
            try:
                self.log(f"[2PC ABORT] Sending to {participant_port} for {txn_id}")
                channel = grpc.insecure_channel(f"localhost:{participant_port}")
                stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                response = stub.TwoPCAbort(abort_request, timeout=2.0)
                channel.close()

                if response and response.aborted:
                    self.log(f"[2PC ABORT] ACKed for {txn_id}")
                    self._complete_2pc(txn_id, success=True, phase='ABORT')
                    return True
                else:
                    self.log(f"[2PC ABORT] No ACK from {participant_port}, timer will cleanup")
                    return False

            except Exception as e:
                self.log(f"[2PC ABORT] Error: {e}, timer will cleanup")
                return False

        # Arm timer BEFORE submitting RPC
        timer = threading.Timer(
            timeout_seconds,
            self._on_abort_timeout,
            args=[txn_id]
        )

        # Register state in unified table
        with self.twopc_lock:
            self.twopc_state[txn_id] = {
                'phase': 'ABORT_SENT',
                'timer': timer,
                'request': abort_request,
                'participant_port': participant_port,
                'timestamp': time.time()
            }

        timer.start()

        # Fire async RPC (single-shot)
        self.twopc_executor.submit(send_rpc)

    def _on_abort_timeout(self, txn_id: str):
        """Timer callback for ABORT timeout - just cleanup (no retry)."""
        with self.twopc_lock:
            if txn_id not in self.twopc_state:
                # Already completed (ACK received before timeout)
                return
            del self.twopc_state[txn_id]

        # Best-effort ABORT: if not ACKed, participant will timeout locks
        self.log(f"[ABORT TIMEOUT] No ACK for {txn_id}, cleanup done (participant will timeout locks)")

    def _complete_2pc(self, txn_id: str, success: bool, phase: str):
        """Helper to complete a 2PC transaction - cancel timer and remove from state."""
        with self.twopc_lock:
            if txn_id not in self.twopc_state:
                return  # Already cleaned up
            state = self.twopc_state.pop(txn_id)
            timer = state.get('timer')
            if timer:
                timer.cancel()
        self.log(f"[2PC COMPLETE] {phase} completed for {txn_id} (success={success})")

    def build_transaction_key(self, request):
        if request is None:
            return None
        txn = getattr(request, "transaction", None)
        sender = getattr(txn, "sender_id", "")
        receiver = getattr(txn, "receiver_id", "")
        amount = getattr(txn, "amount", 0)
        timestamp = getattr(request, "timestamp", 0)
        client_id = getattr(request, "client_id", "")
        return f"{client_id}:{timestamp}:{sender}:{receiver}:{amount}"

    def extract_set_number(self, request):
        timestamp = getattr(request, "timestamp", None)
        # Prefer parsing from client_id pattern "set<id>_..."
        client_id = getattr(request, "client_id", "") or ""
        if client_id.startswith("set"):
            parts = client_id.split("_")
            if parts and parts[0][3:].isdigit():
                try:
                    return int(parts[0][3:])
                except Exception:
                    pass
        if timestamp is None:
            return None
        try:
            return int(timestamp) // self.set_number_factor
        except Exception:
            return None

    def format_request_context(self, request):
        set_num = self.extract_set_number(request)
        txn = getattr(request, "transaction", None)
        if txn is not None:
            return f"set={set_num}, txn={txn.sender_id}->{txn.receiver_id}:{txn.amount}"
        return f"set={set_num}"

    def record_request_event(self, event_type, request=None, sequence_number=None, extra=None):
        entry = {
            "event": event_type,
            "timestamp": datetime.now().isoformat(),
            "sequence_number": sequence_number,
        }

        if request is not None:
            entry["client_id"] = request.client_id
            entry["request_timestamp"] = getattr(request, "timestamp", None)
            if hasattr(request, "transaction"):
                txn = request.transaction
                entry["transaction"] = {
                    "sender": txn.sender_id,
                    "receiver": txn.receiver_id,
                    "amount": txn.amount,
                }
            entry["request_key"] = self.build_transaction_key(request)

        if extra:
            entry["extra"] = extra

        self.request_log.append(entry)

        try:
            with open(self.request_log_file, "w") as f:
                json.dump(self.request_log, f, indent=2, default=str)
        except Exception as exc:
            self.log(f"Error writing request log: {exc}")


class PaxosServiceImplementation(consensus_pb2_grpc.PaxosServiceServicer):
    """Enhanced Paxos service with 2PC support"""

    def __init__(self, node_data, paxos_node):
        self.data = node_data
        self.node = paxos_node

    # ===== Two-Phase Commit (2PC) Handlers =====

    def TwoPCPrepare(self, request, context):
        try:
            # Disabled nodes do not respond - abort immediately
            # This triggers coordinator timeout/error → multicast to all nodes
            if not self.data.is_enabled or self.node.is_failed() or not self.data.is_active:
                context.abort(grpc.StatusCode.UNAVAILABLE, "Node unavailable")
                return

            txn_id = request.transaction_id
            transaction = request.transaction

            self.data.log(
                f"2PC PREPARE RPC received: txn_id={txn_id}, "
                f"{transaction.sender_id}->{transaction.receiver_id}:{transaction.amount}"
            )

            # Deduplication: check if already processed (from multicast)
            if txn_id in self.data.processed_2pc_transactions:
                self.data.log(f"Duplicate 2PC PREPARE txn_id={txn_id}, ignoring")
                return consensus_pb2.TwoPCPrepareResponse(
                    transaction_id=txn_id,
                    prepared=True,
                    message="Already processed (duplicate)"
                )

            # Mark as processed
            self.data.processed_2pc_transactions.add(txn_id)

            # EARLY BACKUP FORWARDING: If we're a backup, forward to leader immediately
            # without doing pre-checks or quorum checks (those are leader's responsibility)
            if not self.data.is_leader:
                leader_port = self.data.get_current_leader_port()
                if leader_port and leader_port != self.data.port:
                    self.data.log(f"Backup forwarding 2PC PREPARE to leader at port {leader_port}")
                    try:
                        channel = grpc.insecure_channel(f"localhost:{leader_port}")
                        stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                        response = stub.TwoPCPrepare(request, timeout=6.0)
                        channel.close()
                        return response
                    except Exception as relay_error:
                        self.data.log(f"Relay to leader failed: {relay_error}")
                        return consensus_pb2.TwoPCPrepareResponse(
                            transaction_id=txn_id,
                            prepared=False,
                            message="TEMPORARY:Leader relay failed"
                        )
                else:
                    # No known leader - return temporary failure
                    self.data.log(f"Backup received 2PC PREPARE but no known leader")
                    return consensus_pb2.TwoPCPrepareResponse(
                        transaction_id=txn_id,
                        prepared=False,
                        message="TEMPORARY:No leader available"
                    )

            # From here on, we are the leader
            # Participant-side lock check before queuing into Paxos (per SKIP/ABORT rules)
            try:
                sender_id = int(transaction.sender_id)
                receiver_id = int(transaction.receiver_id)
                amount = transaction.amount
                prepared, prep_msg = self.data.participant.handle_prepare(
                    txn_id=txn_id,
                    sender_id=sender_id,
                    receiver_id=receiver_id,
                    amount=amount
                )
                if not prepared:
                    # Receiver locked → ABORT back to coordinator (no Paxos enqueue)
                    self.data.log(f"[ABORT] Participant rejecting PREPARE txn_id={txn_id}: {prep_msg}")
                    return consensus_pb2.TwoPCPrepareResponse(
                        transaction_id=txn_id,
                        prepared=False,
                        message=prep_msg
                    )
            except Exception as prep_err:
                self.data.log(f"Error in participant pre-check for txn_id={txn_id}: {prep_err}")
                return consensus_pb2.TwoPCPrepareResponse(
                    transaction_id=txn_id,
                    prepared=False,
                    message=str(prep_err)
                )

            # Create a RequestMessage for Paxos consensus
            # Note: No explicit quorum check needed - Paxos ACCEPT phase will
            # naturally fail if quorum is unavailable
            paxos_request = consensus_pb2.RequestMessage(
                client_id=f"2PC_PREPARE_{txn_id}",
                transaction=transaction,
                timestamp=int(time.time() * 1000)
            )

            # We are the leader (backups returned early above)
            # Create event to wait for verdict
            prepare_event = threading.Event()
            prepare_client_id = paxos_request.client_id  # "2PC_PREPARE_{txn_id}"

            with self.data.pending_2pc_prepare_lock:
                self.data.pending_2pc_prepare_verdicts[prepare_client_id] = {
                    'event': prepare_event,
                    'verdict': None
                }

            # Queue into Paxos
            self.data.client_request_queue.put(paxos_request)
            self.data.log(f"Leader queued 2PC PREPARE into Paxos for txn_id={txn_id}, waiting for verdict...")

            # Wait for verdict with timeout (Paxos consensus + execution)
            verdict_timeout = 5.0  # seconds
            verdict_received = prepare_event.wait(timeout=verdict_timeout)

            # Retrieve and clean up verdict entry
            with self.data.pending_2pc_prepare_lock:
                entry = self.data.pending_2pc_prepare_verdicts.pop(prepare_client_id, None)

            if not verdict_received or entry is None:
                self.data.log(f"[TIMEOUT] 2PC PREPARE verdict timeout for txn_id={txn_id}")
                return consensus_pb2.TwoPCPrepareResponse(
                    transaction_id=txn_id,
                    prepared=False,
                    message="TIMEOUT: Paxos verdict not received"
                )

            verdict = entry.get('verdict')
            self.data.log(f"2PC PREPARE verdict received for txn_id={txn_id}: {verdict}")

            # Determine if PREPARED or ABORTED based on verdict
            # "success" = prepared, "aborted"/"failure" = not prepared
            is_prepared = verdict == "success"
            return consensus_pb2.TwoPCPrepareResponse(
                transaction_id=txn_id,
                prepared=is_prepared,
                message=f"PREPARED" if is_prepared else f"ABORTED ({verdict})"
            )

        except Exception as e:
            self.data.log(f"Error handling 2PC PREPARE: {e}")
            return consensus_pb2.TwoPCPrepareResponse(
                transaction_id=request.transaction_id,
                prepared=False,
                message=f"Error: {str(e)}"
            )

    def TwoPCCommit(self, request, context):
        try:
            # Check if node is disabled
            if not self.data.is_enabled:
                self.data.log("Node disabled; rejecting 2PC COMMIT")
                return consensus_pb2.TwoPCCommitResponse(
                    transaction_id=request.transaction_id,
                    committed=False,
                    message="Node disabled"
                )

            txn_id = request.transaction_id
            transaction = request.transaction

            self.data.log(f"2PC COMMIT RPC received: txn_id={txn_id}")

            # Deduplication: check if already processed (from multicast)
            commit_key = f"COMMIT_{txn_id}"
            if commit_key in self.data.processed_2pc_transactions:
                self.data.log(f"Duplicate 2PC COMMIT txn_id={txn_id}, ignoring")
                return consensus_pb2.TwoPCCommitResponse(
                    transaction_id=txn_id,
                    committed=True,
                    message="Already processed (duplicate)"
                )

            # Mark as processed
            self.data.processed_2pc_transactions.add(commit_key)

            # Create a RequestMessage for Paxos consensus with COMMIT phase marker
            paxos_request = consensus_pb2.RequestMessage(
                client_id=f"2PC_COMMIT_{txn_id}",
                transaction=transaction,
                timestamp=int(time.time() * 1000)
            )

            # If I'm the leader, queue into Paxos
            if self.data.is_leader:
                self.data.client_request_queue.put(paxos_request)
                self.data.log(f"Leader queued 2PC COMMIT into Paxos for txn_id={txn_id}")
                return consensus_pb2.TwoPCCommitResponse(
                    transaction_id=txn_id,
                    committed=True,
                    message="COMMITTED (queued into Paxos)"
                )

            # I'm a backup - try to relay to known leader
            leader_port = self.data.get_current_leader_port()

            if leader_port and leader_port != self.data.port:
                # Relay to known leader
                self.data.log(f"Backup relaying 2PC COMMIT to leader at port {leader_port}")
                try:
                    channel = grpc.insecure_channel(f"localhost:{leader_port}")
                    stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                    response = stub.TwoPCCommit(request, timeout=0.5)
                    channel.close()
                    self.data.log(f"Relayed 2PC COMMIT to leader successfully")
                    return response
                except Exception as relay_error:
                    self.data.log(f"Relay to leader failed: {relay_error}, queuing locally")
                    self.data.pending_2pc_during_election.append(paxos_request)
                    return consensus_pb2.TwoPCCommitResponse(
                        transaction_id=txn_id,
                        committed=True,
                        message="Queued (relay failed, will retry)"
                    )
            elif leader_port == self.data.port:
                # I am the leader according to get_current_leader_port, process as leader
                self.data.log(f"Leader port is self ({leader_port}), processing COMMIT as leader")
                self.data.client_request_queue.put(paxos_request)
                return consensus_pb2.TwoPCCommitResponse(
                    transaction_id=txn_id,
                    committed=True,
                    message="COMMITTED (queued into Paxos)"
                )
            else:
                # Don't know leader - queue it
                self.data.log(f"Leader unknown, queuing 2PC COMMIT")
                self.data.pending_2pc_during_election.append(paxos_request)
                return consensus_pb2.TwoPCCommitResponse(
                    transaction_id=txn_id,
                    committed=True,
                    message="Queued (election in progress)"
                )

        except Exception as e:
            self.data.log(f"Error handling 2PC COMMIT: {e}")
            return consensus_pb2.TwoPCCommitResponse(
                transaction_id=request.transaction_id,
                committed=False,
                message=f"Error: {str(e)}"
            )

    def TwoPCAbort(self, request, context):
        try:
            # Check if node is disabled
            if not self.data.is_enabled:
                self.data.log("Node disabled; rejecting 2PC ABORT")
                return consensus_pb2.TwoPCAbortResponse(
                    transaction_id=request.transaction_id,
                    aborted=True,  # Return True since abort is idempotent
                    message="Node disabled"
                )

            txn_id = request.transaction_id
            transaction = request.transaction

            self.data.log(f"2PC ABORT RPC received: txn_id={txn_id}")

            # Deduplication: check if already processed
            abort_key = f"ABORT_{txn_id}"
            if abort_key in self.data.processed_2pc_transactions:
                self.data.log(f"Duplicate 2PC ABORT txn_id={txn_id}, ignoring")
                return consensus_pb2.TwoPCAbortResponse(
                    transaction_id=txn_id,
                    aborted=True,
                    message="Already processed (duplicate)"
                )

            # Mark as processed
            self.data.processed_2pc_transactions.add(abort_key)

            # Create a RequestMessage for Paxos consensus with ABORT phase marker
            paxos_request = consensus_pb2.RequestMessage(
                client_id=f"2PC_ABORT_{txn_id}",
                transaction=transaction,
                timestamp=int(time.time() * 1000)
            )

            # If I'm the leader, queue into Paxos
            if self.data.is_leader:
                self.data.client_request_queue.put(paxos_request)
                self.data.log(f"Leader queued 2PC ABORT into Paxos for txn_id={txn_id}")
                return consensus_pb2.TwoPCAbortResponse(
                    transaction_id=txn_id,
                    aborted=True,
                    message="ABORTED (queued into Paxos)"
                )

            # I'm a backup - try to relay to known leader
            leader_port = self.data.get_current_leader_port()

            if leader_port and leader_port != self.data.port:
                # Relay to known leader
                self.data.log(f"Backup relaying 2PC ABORT to leader at port {leader_port}")
                try:
                    channel = grpc.insecure_channel(f"localhost:{leader_port}")
                    stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                    response = stub.TwoPCAbort(request, timeout=0.5)
                    channel.close()
                    self.data.log(f"Relayed 2PC ABORT to leader successfully")
                    return response
                except Exception as relay_error:
                    self.data.log(f"Relay to leader failed: {relay_error}, queuing locally")
                    self.data.pending_2pc_during_election.append(paxos_request)
                    return consensus_pb2.TwoPCAbortResponse(
                        transaction_id=txn_id,
                        aborted=True,
                        message="Queued (relay failed, will retry)"
                    )
            elif leader_port == self.data.port:
                # I am the leader according to get_current_leader_port, process as leader
                self.data.log(f"Leader port is self ({leader_port}), processing ABORT as leader")
                self.data.client_request_queue.put(paxos_request)
                return consensus_pb2.TwoPCAbortResponse(
                    transaction_id=txn_id,
                    aborted=True,
                    message="ABORTED (queued into Paxos)"
                )
            else:
                # Don't know leader - queue it
                self.data.log(f"Leader unknown, queuing 2PC ABORT")
                self.data.pending_2pc_during_election.append(paxos_request)
                return consensus_pb2.TwoPCAbortResponse(
                    transaction_id=txn_id,
                    aborted=True,
                    message="Queued (election in progress)"
                )

        except Exception as e:
            self.data.log(f"Error handling 2PC ABORT: {e}")
            return consensus_pb2.TwoPCAbortResponse(
                transaction_id=request.transaction_id,
                aborted=False,
                message=f"Error: {str(e)}"
            )

    # ===== Original Paxos Handlers (from paxos_node_server.py) =====

    def Request(self, request, context):
        try:
            self.node._update_current_set_number(request)

            if self.node.is_failed():
                self.data.log("Node in fail-stop mode; ignoring client request")
                return consensus_pb2.Empty()

            txn_key = self.data.build_transaction_key(request)
            if txn_key and txn_key in self.data.processed_transactions:
                cached = self.data.processed_transactions[txn_key]
                self.data.pending_no_leader_requests.discard(txn_key)
                self.node.record_request_event(
                    "DROPPED_DUPLICATE_REQUEST",
                    request,
                    extra={"verdict": cached.get("verdict")},
                )
                self._respond_with_cached_result(request, cached)
                return consensus_pb2.Empty()

            if not self.data.is_enabled:
                self.node.record_request_event("REQUEST_IGNORED_DISABLED", request)
                self.data.log("Node disabled; ignoring client request")
                return consensus_pb2.Empty()

            # Check consistency level and route accordingly
            consistency_level = getattr(request, 'consistency_level', consensus_pb2.LINEARIZABLE)

            # CONSISTENCY ROUTING: Queue causal/eventual for worker processing (like linearizable)
            # Worker thread handles leader/backup routing, deduplication, etc.
            if consistency_level == consensus_pb2.CAUSAL:
                # Always queue - worker handles leader check and routing
                self._enqueue_causal_request_from_handler(request)
                self.data._reset_leader_timer()
                self.node.record_request_event("CAUSAL_REQUEST_QUEUED", request)
                self.data.log(f"[CAUSAL] Queued causal request: {request.client_id}")
                return consensus_pb2.Empty()

            if consistency_level == consensus_pb2.EVENTUAL:
                # Eventual: Use queue architecture to avoid losing requests during elections
                # Deduplication check first
                txn_key = self.data.build_transaction_key(request)
                if txn_key and txn_key in self.data.processed_transactions:
                    cached = self.data.processed_transactions[txn_key]
                    self.data.log(f"[EVENTUAL] Skipping duplicate {txn_key}")
                    self._respond_with_cached_result(request, cached)
                    return consensus_pb2.Empty()

                # Enqueue for worker processing (handles leader/non-leader routing)
                self.data.eventual_pending_queue.put(request)
                self.data.log(f"[EVENTUAL] Queued eventual request: {request.client_id}")
                return consensus_pb2.Empty()

            # LINEARIZABLE: Queue for full Paxos consensus
            # Cross-shard transactions will have phase="P" assigned automatically
            # and will be routed to coordinator/participant phase execution
            self.data.client_request_queue.put(request)
            self.data._reset_leader_timer()
            self.node.record_request_event("REQUEST_QUEUED", request)
            ctx = self.data.format_request_context(request)
            self.data.log(
                f"Queued client request: {request.client_id} -> {request.transaction} ({ctx})"
            )
            return consensus_pb2.Empty()

        except Exception as e:
            import traceback
            tb = traceback.format_exc()
            self.data.log(f"Error handling request: {e}\n{tb}")
            return consensus_pb2.Empty()

    def Response(self, request, context):
        try:
            result = request.result
            self.data.log(
                f"Received response for client {result.client_id}: {result.verdict}"
            )
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling response: {e}")
            return consensus_pb2.Empty()

    def Prepare(self, request, context):
        try:
            # Isolate disabled, failed, or inactive nodes
            if not self.data.is_enabled:
                return consensus_pb2.Empty()
            if self.node.is_failed():
                return consensus_pb2.Empty()
            if not self.data.is_active:
                return consensus_pb2.Empty()

            incoming = request.ballot_number
            now = time.time()
            self.data.last_prepare_received = now
            self.data.log(
                f"Received PREPARE from term {incoming.term_id}, node {incoming.node_id}"
            )

            if self.data.promised_ballot and not self.node._is_higher_ballot(
                incoming, self.data.promised_ballot
            ):
                return consensus_pb2.Empty()

            if self.node._leader_timer_expired():
                self.node._promise_ballot(incoming)
                self.data.deferred_prepare = None
            else:
                if (
                    self.data.deferred_prepare is None
                    or self.node._is_higher_ballot(incoming, self.data.deferred_prepare)
                ):
                    self.data.deferred_prepare = consensus_pb2.BallotNumber(
                        term_id=incoming.term_id, node_id=incoming.node_id
                    )
                    self.data.log(
                        f"Timer active; queued PREPARE for term "
                        f"{incoming.term_id}.{incoming.node_id}"
                    )

            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling prepare: {e}")
            return consensus_pb2.Empty()

    def Promise(self, request, context):
        try:
            # Isolate disabled, failed, or inactive nodes
            if not self.data.is_enabled:
                return consensus_pb2.Empty()
            if self.node.is_failed():
                return consensus_pb2.Empty()
            if not self.data.is_active:
                return consensus_pb2.Empty()

            ballot = request.ballot_number
            term = (ballot.term_id, ballot.node_id)

            sender_id = getattr(request, "backup_node_id", 0)
            if not sender_id:
                sender_id = ballot.node_id

            promise_data = self.data.promises_received[term]
            if not promise_data["nodes"]:
                promise_data["nodes"].add(self.data.port)
            if sender_id:
                try:
                    sender_port = int(sender_id)
                    promise_data["nodes"].add(sender_port)
                except (TypeError, ValueError):
                    self.data.log(
                        f"Warning: could not parse promise sender id '{sender_id}'"
                    )
            promise_data["accept_tuples"].extend(request.accept_tuples)

            checkpoint_seq = getattr(request, "checkpoint_sequence", 0)
            promise_data["checkpoint_sequences"].append(checkpoint_seq)

            count = len(promise_data["nodes"])  # Total nodes (includes self)
            majority_needed = self.data.get_majority_size()
            self.data.log(f"Promise from {sender_id} for term {term}: count={count}/{majority_needed}, checkpoint_seq={checkpoint_seq}")

            if count >= majority_needed:
                self.node._send_new_view(term, promise_data["accept_tuples"], promise_data["checkpoint_sequences"])
                self.data.promises_received.pop(term, None)
            else:
                self.data.log(f"[QUORUM] Waiting for majority: have {count}, need {majority_needed} for term {term}")

            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling promise: {e}")
            return consensus_pb2.Empty()

    def Accept(self, request, context):
        try:
            # Isolate disabled, failed, or inactive nodes
            if not self.data.is_enabled:
                return consensus_pb2.Empty()
            if self.node.is_failed():
                return consensus_pb2.Empty()
            if not self.data.is_active:
                return consensus_pb2.Empty()

            ballot = request.ballot_number
            seq_num = request.sequence_number
            req = request.message

            self.node._update_current_set_number(req)

            self.data.log(
                f"Received ACCEPT for seq {seq_num}, ballot term {ballot.term_id} ({self.data.format_request_context(req)})"
            )

            # Extract phase early for consistency level routing
            phase = getattr(request, 'phase', '')

            # BALLOT VALIDATION: Must validate ballot before processing ANY phase
            if not (
                self.data.promised_ballot is None
                or self.node._is_higher_ballot(ballot, self.data.promised_ballot)
                or self.node._is_same_ballot(ballot, self.data.promised_ballot)
            ):
                # Stale ballot - ignore regardless of phase
                self.data.log(f"Ignoring ACCEPT with stale ballot {ballot.term_id} (promised: {self.data.promised_ballot.term_id if self.data.promised_ballot else 'None'})")
                return consensus_pb2.Empty()

            # CONSISTENCY ISOLATION: Route causal/eventual to separate handling
            # These must NOT touch linearizable data structures (accepted_proposals, etc.)
            if phase == "causal":
                self.data.log(f"[CAUSAL] ACCEPT handler: sending Accepted back to leader (client={req.client_id})")
                # Causal: Don't store in accepted_proposals (isolation), but DO send Accepted
                # This allows leader to track quorum via existing Accepted handler
                self.data._reset_leader_timer()
                self._send_accepted_to_leader(ballot, seq_num, req, phase="causal")
                return consensus_pb2.Empty()

            if phase == "eventual":
                self.data.log(f"[EVENTUAL] ACCEPT handler: fire-and-forget (client={req.client_id})")
                # Eventual: Fire-and-forget - no storage, no ordering guarantees, no Accepted
                self.data._reset_leader_timer()
                return consensus_pb2.Empty()

            # LINEARIZABLE/2PC: Store in accepted_proposals and send Accepted
            # Store phase from AcceptMessage for 2PC support
            self.data.log(f"[TRACE] ACCEPT handler: seq={seq_num} storing phase='{phase}' in accepted_proposals")
            self.data.accepted_proposals[seq_num] = (ballot, req, phase)
            self.data._reset_leader_timer()

            # LOCK ACQUISITION: Leader-only (backups do not lock)
            # CRITICAL: Skip lock acquisition for COMMIT/ABORT phases (phase="C"/"A")
            # Locks were already acquired during PREPARE phase (phase="P")
            # Attempting to acquire with different txn_id would cause deadlock!
            should_acquire_locks = (
                self.data.is_leader
                and req and req.transaction
                and req.transaction.sender_id not in [NOOP_SENDER_ID, ""]
                and phase not in ["C", "A"]  # Skip for COMMIT/ABORT - locks already held from PREPARE
            )

            if should_acquire_locks:
                try:
                    sender_id = int(req.transaction.sender_id)
                    receiver_id = int(req.transaction.receiver_id)
                    amount = req.transaction.amount
                    timestamp = req.timestamp

                    # Generate deterministic transaction ID for locking
                    # For 2PC transactions, extract the embedded txn_id to ensure consistency
                    client_id = req.client_id
                    if client_id.startswith("2PC_PREPARE_"):
                        txn_id = client_id[len("2PC_PREPARE_"):]
                    elif client_id.startswith("2PC_COMMIT_"):
                        txn_id = client_id[len("2PC_COMMIT_"):]
                    elif client_id.startswith("2PC_ABORT_"):
                        txn_id = client_id[len("2PC_ABORT_"):]
                    else:
                        # Non-2PC: simple deterministic txn_id
                        txn_id = f"{client_id}_{timestamp}"

                    # Determine which accounts this cluster manages
                    accounts_to_lock = []
                    sender_cluster = ClusterConfig.get_cluster_for_account(sender_id)
                    receiver_cluster = ClusterConfig.get_cluster_for_account(receiver_id)

                    if sender_cluster == self.data.cluster_id:
                        accounts_to_lock.append(sender_id)
                    if receiver_cluster == self.data.cluster_id and receiver_id != sender_id:
                        accounts_to_lock.append(receiver_id)

                    # Acquire locks on accounts managed by this cluster
                    if accounts_to_lock:
                        lock_acquired = self.data.lock_manager.try_acquire_locks(
                            accounts_to_lock, txn_id
                        )
                        if lock_acquired:
                            # WAL LOGGING: Log before-state for recovery
                            # Get current balances of locked accounts
                            before_state = {}
                            for account_id in accounts_to_lock:
                                balance = self.data._run_async(self.data.state_store.get_balance(account_id))
                                if balance is None:
                                    balance = 10  # Default initial balance
                                before_state[account_id] = balance

                            # Log to WAL for crash recovery
                            self.data.wal_manager.log_before_state(
                                txn_id, accounts_to_lock, before_state
                            )

                            self.data.log(
                                f"[LOCK] Acquired locks on {accounts_to_lock} for {txn_id} during ACCEPT"
                            )
                            self.data.log(
                                f"[WAL] Logged before-state for {txn_id}: {before_state}"
                            )
                        else:
                            # PERFORMANCE FIX: Send ACCEPTED even if locks fail!
                            # Locks will be retried at execution time.
                            # This prevents leader from waiting forever for ACCEPTED messages.
                            self.data.log(
                                f"[LOCK DEFER] Could not acquire locks on {accounts_to_lock} for {txn_id} "
                                "during ACCEPT - will retry at execution time"
                            )
                            # Don't WAL log yet - will do so when locks acquired at execution
                except (ValueError, AttributeError) as e:
                    # Not a valid transaction (e.g., NOOP), skip locking
                    pass

            self.node.record_request_event(
                "ACCEPTED_PROPOSAL",
                req,
                sequence_number=seq_num,
                extra={"ballot_term": ballot.term_id},
            )
            self._send_accepted_to_leader(ballot, seq_num, req)

            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling accept: {e}")
        return consensus_pb2.Empty()

    def NewView(self, request, context):
        # Isolate disabled, failed, or inactive nodes
        if not self.data.is_enabled:
            return consensus_pb2.Empty()
        if self.node.is_failed():
            return consensus_pb2.Empty()
        if not self.data.is_active:
            return consensus_pb2.Empty()

        ballot = request.ballot_number
        accept_log = request.accepted_messages

        for msg in accept_log:
            self.node._update_current_set_number(msg.message)

        accepted_summary = []
        raw_accepted_messages = []  # Full raw payload for each AcceptedMessage
        for msg in accept_log:
            self.node._update_current_set_number(msg.message)
            summary = {
                "sequence_number": msg.sequence_number,
                "client_id": msg.message.client_id if msg.message else None,
                "sender": (
                    msg.message.transaction.sender_id
                    if msg.message and msg.message.transaction
                    else None
                ),
                "receiver": (
                    msg.message.transaction.receiver_id
                    if msg.message and msg.message.transaction
                    else None
                ),
                "amount": (
                    msg.message.transaction.amount
                    if msg.message and msg.message.transaction
                    else None
                ),
                "accept_ballot_term": (
                    msg.ballot_number.term_id if msg.ballot_number else None
                ),
                "accept_ballot_node": (
                    msg.ballot_number.node_id if msg.ballot_number else None
                ),
            }
            accepted_summary.append(summary)

            # Build raw payload with ALL protobuf fields
            raw_msg = {
                "ballot_number": {
                    "term_id": msg.ballot_number.term_id if msg.ballot_number else None,
                    "node_id": msg.ballot_number.node_id if msg.ballot_number else None,
                },
                "sequence_number": msg.sequence_number,
                "backup_node_id": msg.backup_node_id,
                "phase": msg.phase,
                "message": None,
            }
            if msg.message:
                raw_msg["message"] = {
                    "client_id": msg.message.client_id,
                    "timestamp": msg.message.timestamp,
                    "transaction": None,
                }
                if msg.message.transaction:
                    raw_msg["message"]["transaction"] = {
                        "sender_id": msg.message.transaction.sender_id,
                        "receiver_id": msg.message.transaction.receiver_id,
                        "amount": msg.message.transaction.amount,
                    }
            raw_accepted_messages.append(raw_msg)

        new_view_checkpoint_seq = getattr(request, "checkpoint_sequence", 0)

        self.node.record_request_event(
            "NEW_VIEW_RECEIVED",
            extra={
                "ballot_term": ballot.term_id,
                "ballot_node": ballot.node_id,
                "accepted_messages": accepted_summary,
                "checkpoint_sequence": new_view_checkpoint_seq,
                "raw_payload": {
                    "ballot_number": {
                        "term_id": ballot.term_id,
                        "node_id": ballot.node_id,
                    },
                    "checkpoint_sequence": new_view_checkpoint_seq,
                    "accepted_messages": raw_accepted_messages,
                },
            },
        )

        if (
            self.data.promised_ballot
            and not (
                self.node._is_higher_ballot(ballot, self.data.promised_ballot)
                or self.node._is_same_ballot(ballot, self.data.promised_ballot)
            )
        ):
            return consensus_pb2.Empty()

        self.data.promised_ballot = ballot
        self.data._reset_leader_timer()
        self.data.known_leader_port = ballot.node_id

        if self.data.is_leader and ballot.node_id != self.data.port:
            self.data.is_leader = False
            self.data.log(f"Stepping down: received NEW-VIEW from leader {ballot.node_id}")

        if new_view_checkpoint_seq > self.data.latest_checkpoint_seq:
            self.data.log(
                f"NEW-VIEW indicates checkpoint at seq={new_view_checkpoint_seq}, "
                f"my checkpoint at seq={self.data.latest_checkpoint_seq}, requesting..."
            )
            self.node._request_checkpoint_from_leader(ballot.node_id)

        for accepted_msg in accept_log:
            seq = accepted_msg.sequence_number
            # Extract phase from AcceptedMessage for 2PC support
            phase = getattr(accepted_msg, 'phase', '')
            self.data.accepted_proposals[seq] = (ballot, accepted_msg.message, phase)
            self.data.log(f"Accepted seq={seq} from NEW-VIEW")

            if self.node._is_noop_request(accepted_msg.message):
                self.node.record_request_event(
                    "NOOP_ACCEPTED",
                    accepted_msg.message,
                    sequence_number=seq,
                    extra={"ballot_term": ballot.term_id},
                )

            accepted_msg_to_send = consensus_pb2.AcceptedMessage(
                ballot_number=ballot,
                sequence_number=seq,
                message=accepted_msg.message,
                backup_node_id=self.data.port,
            )

            if ballot.node_id in self.node.peer_stubs:
                self.node.peer_stubs[ballot.node_id].Accepted(accepted_msg_to_send)

        return consensus_pb2.Empty()

    def CatchUp(self, request, context):
        try:
            start_seq = max(1, request.start_sequence)
            max_seq = max(self.data.committed_log.keys(), default=0)
            entries = []

            for seq in range(start_seq, max_seq + 1):
                committed_entry = self.data.committed_log.get(seq)
                if committed_entry is None:
                    continue
                message = (
                    committed_entry.get("request")
                    if isinstance(committed_entry, dict)
                    else committed_entry
                )
                if message is None:
                    continue
                entries.append(
                    consensus_pb2.CatchUpEntry(
                        sequence_number=seq,
                        message=message,
                    )
                )

            return consensus_pb2.CatchUpResponse(entries=entries)
        except Exception as exc:
            self.data.log(f"Error handling catch-up request: {exc}")
            return consensus_pb2.CatchUpResponse()

    def Checkpoint(self, request, context):
        """Handle CHECKPOINT message from leader"""
        try:
            if not self.data.is_enabled or self.data.is_failed:
                return consensus_pb2.Empty()

            checkpoint_msg = request
            seq_num = checkpoint_msg.sequence_number

            if seq_num > self.data.latest_checkpoint_seq:
                self.data.log(
                    f"CHECKPOINT_RECEIVED seq={seq_num}, "
                    f"ballot=({checkpoint_msg.ballot_number.term_id}, "
                    f"{checkpoint_msg.ballot_number.node_id})"
                )
                self.node._apply_checkpoint(checkpoint_msg)

            return consensus_pb2.Empty()
        except Exception as exc:
            self.data.log(f"Error handling checkpoint: {exc}")
            return consensus_pb2.Empty()

    def RequestCheckpoint(self, request, context):
        """Respond to checkpoint request from peer"""
        try:
            if self.data.latest_checkpoint:
                return self.data.latest_checkpoint
            else:
                return consensus_pb2.CheckpointMessage(sequence_number=0)
        except Exception as exc:
            self.data.log(f"Error handling checkpoint request: {exc}")
            return consensus_pb2.CheckpointMessage(sequence_number=0)

    def Accepted(self, request, context):
        try:
            # Isolate disabled, failed, or inactive nodes
            if not self.data.is_enabled:
                return consensus_pb2.Empty()
            if self.node.is_failed():
                return consensus_pb2.Empty()
            if not self.data.is_active:
                return consensus_pb2.Empty()

            ballot = request.ballot_number
            seq = request.sequence_number
            sender = request.backup_node_id
            phase = getattr(request, 'phase', '')

            self.node._update_current_set_number(request.message)

            # CONSISTENCY ISOLATION: Route causal to separate tracking
            # Note: Does NOT use seq (Paxos sequence) - uses (client_id, timestamp) instead
            if phase == "causal":
                self._handle_causal_accepted(ballot, sender, request.message)
                return consensus_pb2.Empty()

            # LINEARIZABLE/2PC: Use standard tracking (accepts_received)
            if seq not in self.data.accepts_received:
                self.data.accepts_received[seq] = {
                    "ballot": ballot,
                    "nodes": set(),
                    "message": request.message,
                }

            current_data = self.data.accepts_received[seq]
            if self.node._is_same_ballot(ballot, current_data["ballot"]):
                current_data["nodes"].add(sender)
                count = len(current_data["nodes"]) + 1  # Total nodes (peers + self)

                majority_needed = self.data.get_majority_size()
                self.data.log(f"ACCEPTED from {sender} for seq={seq}: count={count}/{majority_needed}")

                if count >= majority_needed:
                    self._commit_sequence(seq, current_data["message"], ballot)
                    self.data.accepts_received.pop(seq, None)
                else:
                    self.data.log(f"[QUORUM] Waiting for majority: have {count}, need {majority_needed} for seq={seq}")

            elif self.node._is_higher_ballot(ballot, current_data["ballot"]):
                self.data.accepts_received[seq] = {
                    "ballot": ballot,
                    "nodes": {sender},
                    "message": request.message,
                }
                self.data.log(f"New ballot for seq={seq}, reset tracking")

            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling accepted: {e}")
            return consensus_pb2.Empty()

    def _handle_causal_accepted(self, ballot, sender, message):
        client_id = message.client_id
        timestamp = message.timestamp
        key = (client_id, timestamp)

        # CRITICAL: Check if already committed to prevent duplicate broadcasts
        # This handles late Accepted messages arriving after quorum was reached
        if key in self.data.causal_committed_set:
            self.data.log(f"[CAUSAL] Ignoring late ACCEPTED from {sender} for {client_id}@{timestamp} (already committed)")
            return

        if key not in self.data.causal_accepts_received:
            self.data.causal_accepts_received[key] = {
                "ballot": ballot,
                "nodes": set(),
                "message": message,
            }

        current_data = self.data.causal_accepts_received[key]
        if self.node._is_same_ballot(ballot, current_data["ballot"]):
            current_data["nodes"].add(sender)
            count = len(current_data["nodes"]) + 1  # Peers + self

            majority_needed = self.data.get_majority_size()
            self.data.log(f"[CAUSAL] ACCEPTED from {sender} for {client_id}@{timestamp}: count={count}/{majority_needed}")

            if count >= majority_needed:
                # Quorum achieved - broadcast Commit with phase="causal"
                # Mark as committed BEFORE broadcasting to prevent race conditions
                self.data.causal_committed_set.add(key)
                self._broadcast_causal_commit(current_data["message"], ballot)
                self.data.causal_accepts_received.pop(key, None)
            else:
                self.data.log(f"[CAUSAL] Waiting for quorum: have {count}, need {majority_needed} for {client_id}@{timestamp}")

        elif self.node._is_higher_ballot(ballot, current_data["ballot"]):
            self.data.causal_accepts_received[key] = {
                "ballot": ballot,
                "nodes": {sender},
                "message": message,
            }
            self.data.log(f"[CAUSAL] New ballot for {client_id}@{timestamp}, reset tracking")

    def _broadcast_causal_commit(self, message, ballot):
        client_id = message.client_id
        timestamp = message.timestamp
        self.data.log(f"[CAUSAL] Quorum achieved for {client_id}@{timestamp}, broadcasting Commit")

        commit_msg = consensus_pb2.CommitMessage(
            ballot_number=ballot,
            sequence_number=0,  # Not used for causal - completely isolated from Paxos seq
            message=message,
            phase="causal"
        )

        for port, stub in self.node.peer_stubs.items():
            try:
                stub.Commit(commit_msg)
            except Exception as e:
                self.data.log(f"[CAUSAL] Error sending Commit to {port}: {e}")

    def Commit(self, request, context):
        try:
            # Isolate disabled, failed, or inactive nodes
            if not self.data.is_enabled:
                return consensus_pb2.Empty()
            if self.node.is_failed():
                return consensus_pb2.Empty()
            if not self.data.is_active:
                return consensus_pb2.Empty()

            seq_num = request.sequence_number
            req = request.message

            self.node._update_current_set_number(req)

            # Extract phase directly from CommitMessage (preferred) or fall back to accepted_proposals
            phase = getattr(request, 'phase', '')
            self.data.log(
                f"Received COMMIT for seq {seq_num} phase='{phase}' ({self.data.format_request_context(req)})"
            )

            # CONSISTENCY ISOLATION: Route causal/eventual to separate handling
            # These must NOT touch linearizable data structures
            if phase == "causal":
                self.data.log(f"[CAUSAL] COMMIT handler: routing causal request separately (client={req.client_id})")
                self._handle_causal_commit(req)
                self.data._reset_leader_timer()
                return consensus_pb2.Empty()

            if phase == "eventual":
                self.data.log(f"[EVENTUAL] COMMIT handler: routing eventual request separately (client={req.client_id})")
                self._handle_eventual_commit(req)
                self.data._reset_leader_timer()
                return consensus_pb2.Empty()

            # From here on: linearizable/2PC path only
            is_noop = self.node._is_noop_request(req)
            txn_key = None if is_noop else self.data.build_transaction_key(req)
            if txn_key and txn_key in self.data.processed_transactions:
                self.data.log(
                    f"Duplicate transaction detected for seq {seq_num}; dropping commit ({self.data.format_request_context(req)})"
                )
                self.node.record_request_event(
                    "COMMIT_DUPLICATE_DROPPED",
                    req,
                    sequence_number=seq_num,
                    extra={"verdict": self.data.processed_transactions[txn_key].get("verdict")},
                )
                return consensus_pb2.Empty()

            # Get phase from accepted_proposals if not in CommitMessage
            if not phase:
                if seq_num in self.data.accepted_proposals:
                    _, _, phase = self.data.accepted_proposals[seq_num]
                    self.data.log(f"[TRACE] COMMIT handler: seq={seq_num} extracted phase='{phase}' from accepted_proposals")
                else:
                    # COMMIT arrived before ACCEPT - determine phase from request and add to accepted_proposals
                    # This is safe in non-Byzantine Paxos: if leader sent COMMIT, quorum was already achieved
                    phase = self.node._determine_transaction_phase(req)
                    self.data.accepted_proposals[seq_num] = (request.ballot_number, req, phase)
                    self.data.log(f"[TRACE] COMMIT handler: seq={seq_num} NOT in accepted_proposals, determined phase='{phase}' and added to accepted_proposals")

            # Store as dict with request and phase for 2PC support
            self.data.committed_log[seq_num] = {"request": req, "phase": phase}
            self.data._reset_leader_timer()
            self.data.log(f"Stored committed seq={seq_num} phase='{phase}'; checking execution order")

            if txn_key:
                entry = self.data.processed_transactions.setdefault(txn_key, {})
                entry.setdefault("verdict", None)
                entry["ballot"] = {
                    "term_id": request.ballot_number.term_id,
                    "node_id": request.ballot_number.node_id,
                }
                entry["sequence_number"] = seq_num
                self.data.processed_transactions[txn_key] = entry

            self.node.record_request_event(
                "COMMIT_RECORDED",
                req,
                sequence_number=seq_num,
                extra={
                    "ballot_term": request.ballot_number.term_id,
                    "is_noop": is_noop,
                },
            )

            self.node._apply_commits_in_order()
            executed_up_to = self.data.last_executed_sequence
            if executed_up_to >= seq_num:
                self.data.log(
                    f"Executed committed seq={seq_num}; executed through seq={executed_up_to}"
                )
            else:
                self.data.log(
                    f"Commit pending execution for seq={seq_num}; executed through seq={executed_up_to}"
                )

            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling commit: {e}")
            return consensus_pb2.Empty()

    def DisableNode(self, request, context):
        try:
            self.data.log("Received DISABLE-NODE request")
            self.node.disable_node()
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling disable node: {e}")
            return consensus_pb2.Empty()

    def EnableNode(self, request, context):
        try:
            self.data.log("Received ENABLE-NODE request")
            self.node.enable_node()
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling enable node: {e}")
            return consensus_pb2.Empty()

    def LeaderFailure(self, request, context):
        try:
            self.data.log("Received LEADER-FAILURE notification")
            if self.data.is_leader:
                self.node.fail_for_current_set()
            else:
                self.data.log("Not leader; ignoring LF command")
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling leader failure: {e}")
            return consensus_pb2.Empty()

    def Heartbeat(self, request, context):
        try:
            # Isolate disabled or failed nodes
            if not self.data.is_enabled:
                return consensus_pb2.Empty()
            if self.node.is_failed():
                return consensus_pb2.Empty()
            if not self.data.is_active:
                return consensus_pb2.Empty()

            # If this node is currently leader, step down (split-brain prevention)
            if self.data.is_leader:
                self.data.log("Received heartbeat while leader - stepping down to prevent split-brain")
                self.node._become_backup(None)  # Step down, leader unknown until NEW-VIEW arrives

            self.data._reset_leader_timer()
            self.data.log("Received heartbeat; timer reset")
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling heartbeat: {e}")
            return consensus_pb2.Empty()

    def _get_causal_client_lock(self, client_id: str) -> threading.Lock:
        # Brief lock to access/create the client lock
        with self.data.causal_locks_lock:
            if client_id not in self.data.causal_client_locks:
                self.data.causal_client_locks[client_id] = threading.Lock()
            return self.data.causal_client_locks[client_id]

    def _enqueue_causal_request_from_handler(self, request):
        import collections

        client_id = request.client_id
        client_lock = self._get_causal_client_lock(client_id)

        with client_lock:
            with self.data.causal_pending_lock:
                if client_id not in self.data.causal_pending_requests:
                    self.data.causal_pending_requests[client_id] = collections.deque()
                queue = self.data.causal_pending_requests[client_id]

            queue.append(request)
            queue_len = len(queue)

        self.data.log(f"[CAUSAL] Enqueued from handler for {client_id}, queue_len={queue_len}")

    def _handle_causal_request(self, request):
        try:
            client_id = request.client_id
            txn = request.transaction
            sender_id = int(txn.sender_id)
            receiver_id = int(txn.receiver_id)

            # 1. Reject cross-shard transactions - causal only supports intra-shard
            sender_cluster = ClusterConfig.get_cluster_for_account(sender_id)
            receiver_cluster = ClusterConfig.get_cluster_for_account(receiver_id)
            if sender_cluster != receiver_cluster:
                self.data.log(
                    f"[CAUSAL] ABORT: Cross-shard not supported for causal consistency "
                    f"({sender_id}@c{sender_cluster} -> {receiver_id}@c{receiver_cluster})"
                )
                self._send_causal_response(request, "aborted")
                return

            # 2. Update per-client causal sequence
            current_seq = self.data.causal_client_seq.get(client_id, 0)
            new_seq = current_seq + 1

            # 3. Execute the transaction immediately (no waiting for Paxos consensus)
            verdict = self.data.execute_transaction_sync(request.transaction, "causal", request)

            # 4. Update causal sequence tracking only on success
            if verdict == "success":
                self.data.causal_client_seq[client_id] = new_seq

            self.data.log(
                f"[CAUSAL] Leader executed causal request for client {client_id}, "
                f"seq={new_seq}, verdict={verdict}"
            )

            # 5. Cache result for deduplication (like linearizable)
            txn_key = self.data.build_transaction_key(request)
            if txn_key:
                self.data.processed_transactions[txn_key] = {
                    "verdict": verdict,
                    "client_id": client_id,
                    "consistency": "causal"
                }
                self.data.log(f"[CAUSAL] Cached result for dedup: {txn_key} -> {verdict}")

            # 6. Respond to client immediately (before replication)
            self._send_causal_response(request, verdict)

            # 7. Only replicate if transaction succeeded
            if verdict == "success":
                # Async replicate to backups via Paxos (Accept → Commit)
                # Note: Does NOT pass causal sequence - uses (client_id, timestamp) for identification
                self._replicate_causal_async(request)
            else:
                self.data.log(f"[CAUSAL] Skipping replication - transaction failed: {verdict}")

        except Exception as e:
            self.data.log(f"[CAUSAL] Error handling causal request: {e}")

    def _handle_eventual_request(self, request):
        try:
            # Execute immediately with no ordering guarantees
            verdict = self.data.execute_transaction_sync(request.transaction, "eventual", request)

            self.data.log(
                f"[EVENTUAL] Leader executed eventual request for client {request.client_id}, "
                f"verdict={verdict}"
            )

            # Cache result for deduplication (like linearizable)
            txn_key = self.data.build_transaction_key(request)
            if txn_key:
                self.data.processed_transactions[txn_key] = {
                    "verdict": verdict,
                    "client_id": request.client_id,
                    "consistency": "eventual"
                }
                self.data.log(f"[EVENTUAL] Cached result for dedup: {txn_key} -> {verdict}")

            # Respond to client immediately
            self._send_eventual_response(request, verdict)

            # Only replicate if transaction succeeded
            if verdict == "success":
                # Fire-and-forget replicate to backups (Commit with phase="eventual")
                self._replicate_eventual_async(request)
            else:
                self.data.log(f"[EVENTUAL] Skipping replication - transaction failed: {verdict}")

        except Exception as e:
            self.data.log(f"[EVENTUAL] Error handling eventual request: {e}")

    def _send_causal_response(self, request, verdict):
        """Send response to client for causal consistency request."""
        try:
            # Use the same pattern as linearizable responses
            self._send_response_to_client(
                request,
                self.data.current_ballot,
                verdict,
                sequence_number=0,  # Causal doesn't use Paxos sequence numbers
                note="causal"
            )
        except Exception as e:
            self.data.log(f"[CAUSAL] Error sending response: {e}")

    def _send_eventual_response(self, request, verdict):
        """Send response to client for eventual consistency request."""
        try:
            # Use the same pattern as linearizable responses
            self._send_response_to_client(
                request,
                self.data.current_ballot,
                verdict,
                sequence_number=0,  # Eventual doesn't use Paxos sequence numbers
                note="eventual"
            )
        except Exception as e:
            self.data.log(f"[EVENTUAL] Error sending response: {e}")

    def _replicate_causal_async(self, request):
        import threading

        client_id = request.client_id
        timestamp = request.timestamp

        def _do_causal_replication():
            try:
                ballot = self.data.current_ballot

                # Create Accept message with phase="causal"
                # sequence_number=0 (not used for causal - completely isolated from Paxos seq)
                accept_msg = consensus_pb2.AcceptMessage(
                    ballot_number=ballot,
                    sequence_number=0,  # Not used for causal
                    message=request,
                    phase="causal"
                )

                self.data.log(f"[CAUSAL] Sending Accept to backups for {client_id}@{timestamp}")

                # Send Accept to all backups
                # Backups will respond with Accepted, which triggers quorum tracking
                # in _handle_causal_accepted and eventual Commit broadcast
                for port in self.data.other_node_ports:
                    try:
                        stub = self.node.peer_stubs.get(port)
                        if stub:
                            # Fire-and-forget: short timeout since Accept returns Empty
                            # Backup will send Accepted back via separate RPC
                            stub.Accept(accept_msg, timeout=1.0)
                            self.data.log(f"[CAUSAL] Accept sent to {port} for {client_id}@{timestamp}")
                    except Exception as e:
                        self.data.log(f"[CAUSAL] Accept failed to port {port}: {e}")

                # Quorum tracking and Commit broadcast handled by Accepted handler

            except Exception as e:
                self.data.log(f"[CAUSAL] Error in async Paxos replication: {e}")

        # Run replication in background thread
        threading.Thread(target=_do_causal_replication, daemon=True).start()

    def _replicate_eventual_async(self, request):
        """Fire-and-forget replicate eventual request to backups using Commit with phase='eventual'."""
        try:
            commit_msg = consensus_pb2.CommitMessage(
                ballot_number=self.data.current_ballot,
                sequence_number=0,  # Not used for eventual
                message=request,
                phase="eventual"
            )

            # Send to all backup nodes (fire-and-forget, no guarantees)
            for port in self.data.other_node_ports:
                try:
                    stub = self.node.peer_stubs.get(port)
                    if stub:
                        stub.Commit(commit_msg)
                except Exception as e:
                    # Fire-and-forget: log but don't fail
                    pass
        except Exception as e:
            self.data.log(f"[EVENTUAL] Error in async replication: {e}")

    def _handle_causal_commit(self, req):
        try:
            client_id = req.client_id
            timestamp = req.timestamp
            key = (client_id, timestamp)

            # CRITICAL: Prevent duplicate execution if same Commit arrives twice
            if key in self.data.causal_committed_set:
                self.data.log(f"[CAUSAL] Ignoring duplicate COMMIT for {client_id}@{timestamp} (already executed)")
                return

            # Mark as committed BEFORE executing to prevent races
            self.data.causal_committed_set.add(key)

            # Update per-client causal sequence
            current_seq = self.data.causal_client_seq.get(client_id, 0)
            new_seq = current_seq + 1

            # Execute the transaction
            verdict = self.data.execute_transaction_sync(req.transaction, "causal", req)

            # Update causal sequence tracking
            self.data.causal_client_seq[client_id] = new_seq

            self.data.log(
                f"[CAUSAL] Executed causal commit for client {client_id}, "
                f"seq={new_seq}, verdict={verdict}"
            )
        except Exception as e:
            self.data.log(f"[CAUSAL] Error handling causal commit: {e}")

    def _handle_eventual_commit(self, req):
        try:
            # Execute immediately with no ordering guarantees
            verdict = self.data.execute_transaction_sync(req.transaction, "eventual", req)

            self.data.log(
                f"[EVENTUAL] Executed eventual commit for client {req.client_id}, "
                f"verdict={verdict}"
            )
        except Exception as e:
            self.data.log(f"[EVENTUAL] Error handling eventual commit: {e}")

    def _send_accepted_to_leader(self, ballot, seq_num, request, phase=''):
        try:
            accepted_msg = consensus_pb2.AcceptedMessage(
                ballot_number=ballot,
                sequence_number=seq_num,
                message=request,
                backup_node_id=self.data.port,
                phase=phase,  # Include phase for consistency level routing
            )

            leader_port = ballot.node_id
            stub = self.node.peer_stubs.get(leader_port)
            if stub is None:
                try:
                    channel = grpc.insecure_channel(f"localhost:{leader_port}")
                    stub = consensus_pb2_grpc.PaxosServiceStub(channel)

                    # CRITICAL: Only cache stub if leader is in same cluster
                    # This prevents cross-cluster port pollution in peer_stubs
                    same_cluster_ports = set(self.data.other_node_ports) | {self.data.port}
                    if leader_port in same_cluster_ports:
                        self.node.peer_stubs[leader_port] = stub
                        self.data.log(f"Recreated stub to leader {leader_port}")
                    else:
                        # Cross-cluster leader - use temporary stub without caching
                        self.data.log(f"WARNING: Received ACCEPT from cross-cluster leader {leader_port} - using temporary stub")
                        channel_to_close = channel  # Will close after use
                except Exception as e:
                    self.data.log(f"Failed to create stub for leader {leader_port}: {e}")
                    return

            try:
                stub.Accepted(accepted_msg)
                self.data.log(f"Sent ACCEPTED to leader {leader_port}")
            except Exception as e:
                self.data.log(f"Error sending ACCEPTED to {leader_port}: {e}")
        except Exception as e:
            self.data.log(f"Error sending ACCEPTED: {e}")

    def _send_response_to_client(
        self, request, ballot, verdict, sequence_number=None, note=None
    ):
        # Handle 2PC phase responses:
        # - 2PC_PREPARE_*: Internal participant operation, skip response
        # - 2PC_COMMIT_*: Final result, extract original client_id and send response
        # - 2PC_ABORT_*: Final result, extract original client_id and send response
        client_id = request.client_id

        if client_id.startswith("2PC_PREPARE_"):
            # Signal the pending verdict event so TwoPCPrepare RPC can respond
            with self.data.pending_2pc_prepare_lock:
                if client_id in self.data.pending_2pc_prepare_verdicts:
                    entry = self.data.pending_2pc_prepare_verdicts[client_id]
                    entry['verdict'] = verdict
                    entry['event'].set()
                    self.data.log(f"2PC PREPARE verdict signaled: client_id={client_id}, verdict={verdict}")
                else:
                    self.data.log(f"No pending event for 2PC PREPARE: {client_id}")
            return
        elif client_id.startswith("2PC_COMMIT_"):
            # Extract original client_id from txn_id
            # txn_id format: {original_client_id}_{timestamp}
            txn_id = client_id[len("2PC_COMMIT_"):]
            # Strip the timestamp suffix to get original_client_id
            last_underscore = txn_id.rfind('_')
            if last_underscore > 0:
                original_client_id = txn_id[:last_underscore]
            else:
                original_client_id = txn_id  # fallback
            self.data.log(f"2PC COMMIT response: routing to original client_id={original_client_id}")
            # Create modified request with original client_id for response
            request = consensus_pb2.RequestMessage(
                client_id=original_client_id,
                transaction=request.transaction,
                timestamp=request.timestamp
            )
        elif client_id.startswith("2PC_ABORT_"):
            # Extract original client_id from txn_id
            # txn_id format: {original_client_id}_{timestamp}
            txn_id = client_id[len("2PC_ABORT_"):]
            # Strip the timestamp suffix to get original_client_id
            last_underscore = txn_id.rfind('_')
            if last_underscore > 0:
                original_client_id = txn_id[:last_underscore]
            else:
                original_client_id = txn_id  # fallback
            self.data.log(f"2PC ABORT response: routing to original client_id={original_client_id}")
            # Create modified request with original client_id for response
            request = consensus_pb2.RequestMessage(
                client_id=original_client_id,
                transaction=request.transaction,
                timestamp=request.timestamp
            )

        # Ensure verdict is a plain string (not coroutine/future)
        safe_verdict = verdict
        if verdict is None:
            safe_verdict = ""
        else:
            try:
                # Await coroutines if someone passed execute_transaction directly
                if hasattr(verdict, "__await__"):
                    safe_verdict = verdict.send(None)  # will raise if not awaited correctly
            except Exception:
                # Fallback to str on any issue
                safe_verdict = str(verdict)
            if not isinstance(safe_verdict, str):
                safe_verdict = str(safe_verdict)
        result = consensus_pb2.Result(
            request=request,
            ballot_number=ballot,
            client_id=request.client_id,
            verdict=safe_verdict,
        )

        response_msg = consensus_pb2.ResponseMessage(result=result)
        seq = sequence_number
        if seq is None and hasattr(request, "sequence_number"):
            seq = request.sequence_number
        seq_info = f", seq={seq}" if seq is not None else ""
        stub = self.node.get_client_stub()
        if stub is None:
            self.data.log(
                f"Unable to send response to client {request.client_id}{seq_info}: {verdict} (no client stub)"
            )
            return

        note_suffix = f" [{note}]" if note else ""
        try:
            stub.Response(response_msg)
            context = self.data.format_request_context(request)
            self.data.log(
                f"Sent response to client {request.client_id}{seq_info}: {verdict}{note_suffix} ({context})"
            )
        except Exception as exc:
            # If response fails (e.g., channel inactive), retry with fresh channel
            self.data.log(
                f"Failed to send response to client {request.client_id}{seq_info}: {exc}, retrying with fresh channel..."
            )
            try:
                # Close stale channel and create fresh one
                self.node.close_client_stub()
                stub = self.node.get_client_stub()
                if stub:
                    stub.Response(response_msg)
                    context = self.data.format_request_context(request)
                    self.data.log(
                        f"Sent response to client {request.client_id}{seq_info} (retry succeeded): {verdict}{note_suffix} ({context})"
                    )
                else:
                    self.data.log(
                        f"Failed to create fresh client stub for {request.client_id}{seq_info}"
                    )
            except Exception as retry_exc:
                self.data.log(
                    f"Retry failed for {request.client_id}{seq_info}: {retry_exc}"
                )

    def _respond_with_cached_result(self, request, cached_entry):
        if not cached_entry:
            return

        verdict = cached_entry.get("verdict")
        if verdict is None:
            self.data.log(
                f"Cached response for {request.client_id} pending (no verdict yet)"
            )
            return

        # Don't send cached response for 2pc_pending - let client retry
        # The COMMIT or ABORT phase will send the final response
        if verdict == "2pc_pending":
            self.data.log(
                f"Cached response for {request.client_id} is 2pc_pending - no response (client will retry)"
            )
            return

        ballot_info = cached_entry.get("ballot")
        ballot = consensus_pb2.BallotNumber(
            term_id=ballot_info.get("term_id", self.data.current_ballot.term_id)
            if ballot_info
            else self.data.current_ballot.term_id,
            node_id=ballot_info.get("node_id", self.data.port)
            if ballot_info
            else self.data.port,
        )
        seq = cached_entry.get("sequence_number")
        self._send_response_to_client(
            request, ballot, verdict, sequence_number=seq, note="cached"
        )

    def _commit_sequence(self, seq, message, ballot):
        if seq in self.data.committed_log:
            self.data.log(f"Seq {seq} already committed; skipping recommit")
            return

        # Get phase from accepted_proposals if available
        phase = ''
        if seq in self.data.accepted_proposals:
            _, _, phase = self.data.accepted_proposals[seq]

        # Store as dict with request and phase for 2PC support
        self.data.committed_log[seq] = {"request": message, "phase": phase}

        is_noop = self.node._is_noop_request(message)
        self.data.placeholder_sequences.discard(seq)

        txn_key = None if is_noop else self.data.build_transaction_key(message)
        if txn_key:
            entry = self.data.processed_transactions.setdefault(txn_key, {})
            entry["ballot"] = {
                "term_id": ballot.term_id,
                "node_id": ballot.node_id,
            }
            entry["sequence_number"] = seq
            entry.setdefault("verdict", None)
            self.data.processed_transactions[txn_key] = entry

        if self.data.is_leader and not is_noop:
            self.node._pending_client_responses[seq] = True
            self.node.record_request_event(
                "LEADER_COMMIT_RECORDED",
                message,
                sequence_number=seq,
                extra={"ballot_term": ballot.term_id},
            )
        elif is_noop:
            self.node.record_request_event(
                "NOOP_COMMIT_RECORDED",
                message,
                sequence_number=seq,
                extra={"ballot_term": ballot.term_id},
            )

        commit_msg = consensus_pb2.CommitMessage(
            ballot_number=ballot,
            sequence_number=seq,
            message=message,
            phase=phase  # Include phase for 2PC/consistency level routing
        )
        for port, stub in self.node.peer_stubs.items():
            try:
                stub.Commit(commit_msg)
            except Exception as e:
                self.data.log(f"Error sending COMMIT to {port}: {e}")

        self.node._apply_commits_in_order()
        executed_up_to = self.data.last_executed_sequence
        if executed_up_to >= seq:
            self.data.log(
                f"Committed seq={seq}; executed through seq={executed_up_to}"
            )
        else:
            self.data.log(
                f"Committed seq={seq}; awaiting ordered execution (executed through {executed_up_to})"
            )


class StableLeaderPaxosNode:
    """Enhanced Stable Leader Paxos Node with database and 2PC support"""

    def __init__(self, node_id, port, cluster_id, other_node_ports, leader_port=None,
                 checkpoint_period=CHECKPOINT_PERIOD, enable_log_trimming=False, db_config=None):
        self.data = PaxosNodeData(
            node_id, port, cluster_id,
            checkpoint_period=checkpoint_period,
            enable_log_trimming=enable_log_trimming,
            db_config=db_config
        )
        self.data.other_node_ports = other_node_ports
        self.server = None
        self.service_impl = PaxosServiceImplementation(self.data, self)
        self.data.paxos_node = self  # Back-reference for direct request injection
        self._heartbeat_thread = None
        self._client_channel = None
        self._client_stub = None
        self._pending_client_responses = {}
        self._commit_lock = threading.Lock()
        self._catchup_in_progress = False

        # Set initial leader
        self.data.is_leader = False
        self.data.log("Initialized as BACKUP")

        # Load existing state
        self.load_existing_state()

        # Initialize 2PC components now that node exists
        self.data.coordinator = TwoPhaseCommitCoordinator(
            node=self.data,
            cluster_config=ClusterConfig
        )
        self.data.participant = TwoPhaseCommitParticipant(
            node=self.data,
            cluster_config=ClusterConfig
        )

        # Setup neighbor node stubs
        self.peer_stubs = {}
        for peer_port in other_node_ports:
            try:
                channel = grpc.insecure_channel(f"localhost:{peer_port}")
                stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                self.peer_stubs[peer_port] = stub
            except Exception as e:
                self.data.log(f"Failed to connect to peer {peer_port}: {e}")

    # ===== No-op helpers =====

    def _is_noop_request(self, request):
        return request is not None and request.client_id == NOOP_CLIENT_ID

    def _make_noop_request(self, sequence_number):
        return consensus_pb2.RequestMessage(
            client_id=NOOP_CLIENT_ID,
            transaction=consensus_pb2.Transaction(
                sender_id=NOOP_SENDER_ID,
                receiver_id=NOOP_RECEIVER_ID,
                amount=0,
            ),
            timestamp=int(time.time() * 1000),
        )

    # ===== Checkpointing =====

    def _generate_and_broadcast_checkpoint(self):
        """Leader generates and broadcasts checkpoint using CheckpointManager"""
        seq_num = self.data.last_executed_sequence

        # Get current account balances from database
        try:
            # Get all balances (simplified - in production, might need pagination)
            balances = {}
            # For now, we'll capture a snapshot of known accounts
            # TODO: Implement proper balance snapshot from database
            # balances_sample = self.data._run_async(self.data.state_store.get_balance(1))  # Example (commented out)

            # Create checkpoint using checkpoint manager
            checkpoint = self.data.checkpoint_manager.generate_checkpoint(
                sequence_number=seq_num,
                account_balances=balances,  # This should come from database
                ballot_term=self.data.current_ballot.term_id,
                ballot_node=self.data.current_ballot.node_id
            )

            # Convert to protobuf message
            checkpoint_msg = consensus_pb2.CheckpointMessage(
                sequence_number=seq_num,
                account_balances=checkpoint['account_balances'],
                ballot_number=self.data.current_ballot
            )

            self.data.log(
                f"CHECKPOINT_GENERATED at seq={seq_num}, "
                f"ballot=({self.data.current_ballot.term_id}, {self.data.current_ballot.node_id})"
            )

            # Broadcast to all nodes
            for port, stub in self.peer_stubs.items():
                try:
                    stub.Checkpoint(checkpoint_msg)
                except Exception as e:
                    self.data.log(f"Failed to send checkpoint to {port}: {e}")

            # Apply to self
            self._apply_checkpoint(checkpoint_msg)

            # Reset counter
            self.data.commits_since_checkpoint = 0

        except Exception as e:
            self.data.log(f"Error generating checkpoint: {e}")

    def _apply_checkpoint(self, checkpoint_msg):
        """Apply received checkpoint using CheckpointManager"""
        try:
            seq_num = checkpoint_msg.sequence_number

            # Update checkpoint state
            self.data.latest_checkpoint = checkpoint_msg
            self.data.latest_checkpoint_seq = seq_num

            # Save checkpoint using checkpoint manager
            checkpoint_data = {
                'sequence_number': seq_num,
                'ballot_term': checkpoint_msg.ballot_number.term_id,
                'ballot_node': checkpoint_msg.ballot_number.node_id,
                'account_balances': dict(checkpoint_msg.account_balances),
                'timestamp': time.time()
            }

            self.data.checkpoint_manager.save_checkpoint(checkpoint_data)

            # Apply checkpoint to database
            for account_id, balance in checkpoint_msg.account_balances.items():
                self.data._run_async(self.data.state_store.update_balance(account_id, balance))

            self.data.log(
                f"CHECKPOINT_APPLIED seq={seq_num}, balances={dict(checkpoint_msg.account_balances)}"
            )

        except Exception as e:
            self.data.log(f"Error applying checkpoint: {e}")

    def _request_checkpoint_from_leader(self, leader_port):
        """Request latest checkpoint from leader"""
        try:
            stub = self._get_peer_stub(leader_port)
            if stub is None:
                self.data.log(f"Cannot request checkpoint: no stub for leader {leader_port}")
                return

            request = consensus_pb2.CheckpointRequest(requester_port=self.data.port)
            checkpoint = stub.RequestCheckpoint(request, timeout=2.0)

            if checkpoint.sequence_number > 0:
                self.data.log(f"Received checkpoint seq={checkpoint.sequence_number} from leader {leader_port}")
                self._apply_checkpoint(checkpoint)
            else:
                self.data.log(f"Leader {leader_port} has no checkpoint to share")
        except Exception as e:
            self.data.log(f"Failed to request checkpoint from leader {leader_port}: {e}")

    # ===== Node lifecycle =====

    def _update_current_set_number(self, request):
        if request is None:
            return None
        set_num = self.data.extract_set_number(request)
        if set_num is None:
            return None

        if set_num > self.data.current_set_number:
            self.data.current_set_number = set_num

        if (
            self.data.is_failed
            and self.data.fail_hold_set is not None
            and set_num > self.data.fail_hold_set
        ):
            self.data.fail_hold_set = None
            self.recover_from_failure()

        return set_num

    def disable_node(self):
        if not self.data.is_enabled:
            return
        self.data.is_enabled = False
        if self.data.is_leader:
            self._become_backup(self.data.known_leader_port or self.data.port)
        self.data.log("Node disabled")

    def enable_node(self):
        was_enabled = self.data.is_enabled
        self.data.is_enabled = True
        self.data._reset_leader_timer()
        self.data.pending_no_leader_requests.clear()
        self._synchronize_next_sequence()

        recovered = False
        if self.data.is_failed:
            self.recover_from_failure()
            recovered = True
        else:
            self._catch_up_from_cluster()

        if not was_enabled:
            self.data.log("Node enabled")
        elif not recovered:
            self.data.log("Enable request processed; node already enabled")

        self._apply_commits_in_order()

    def fail_for_current_set(self):
        if self.data.is_failed:
            return
        self.data.is_failed = True
        self._pending_client_responses.clear()
        self.data.fail_hold_set = self.data.current_set_number or 0
        if self.data.is_leader:
            self.data.is_leader = False
            self.data.log("*** LEADER step-down due to LF command ***")
        else:
            self.data.log("Node entering fail-stop mode due to LF command")

    def recover_from_failure(self):
        if not self.data.is_failed:
            return
        self.data.is_failed = False
        self.data._reset_leader_timer()
        self._catch_up_from_cluster()
        self._synchronize_next_sequence()
        self.data.fail_hold_set = None
        self.data.log("Node recovered from fail-stop mode")
        self._apply_commits_in_order()

    def is_failed(self):
        return self.data.is_failed

    def load_existing_state(self):
        """Load existing state from checkpoint manager and database"""
        checkpoint = self.data.load_checkpoint()
        if checkpoint:
            # Apply checkpoint to initialize balances
            try:
                balances = checkpoint.get('account_balances', {})
                for account_id, balance in balances.items():
                    self.data._run_async(self.data.state_store.update_balance(account_id, balance))
                self.data.log(
                    f"Node initialized from checkpoint: seq={checkpoint.get('sequence_number', 0)}, "
                    f"{len(balances)} accounts"
                )
            except Exception as e:
                self.data.log(f"Error applying checkpoint balances: {e}")

        # WAL-BASED LOCK RECOVERY: Re-acquire locks for uncommitted transactions
        self._recover_locks_from_wal()

    def _recover_locks_from_wal(self):
        try:
            wal_entries = self.data.wal_manager.get_all_entries()
            if not wal_entries:
                return

            self.data.log(f"[RECOVERY] Found {len(wal_entries)} uncommitted transactions in WAL")

            for txn_id, entry in wal_entries.items():
                # Re-acquire locks for this transaction
                lock_acquired = self.data.lock_manager.try_acquire_locks(
                    entry.account_ids, txn_id, timeout_ms=0  # No timeout for recovery
                )
                if lock_acquired:
                    self.data.log(
                        f"[RECOVERY] Re-acquired locks for {txn_id} on accounts {entry.account_ids}"
                    )
                else:
                    self.data.log(
                        f"[RECOVERY] WARNING: Failed to re-acquire locks for {txn_id} on {entry.account_ids}"
                    )

            self.data.log(f"[RECOVERY] Lock recovery completed")
        except Exception as e:
            self.data.log(f"[RECOVERY] Error recovering locks from WAL: {e}")

    def record_request_event(self, event_type, request=None, sequence_number=None, extra=None):
        self.data.record_request_event(
            event_type, request=request, sequence_number=sequence_number, extra=extra
        )

    # ===== Commit execution =====

    def _apply_commits_in_order(self):
        """Apply committed transactions in sequence order (using database)"""
        if not self.data.is_enabled or self.data.is_failed:
            return

        for retry in range(2):
            needs_catchup = False

            with self._commit_lock:
                max_committed_seq = max(self.data.committed_log.keys(), default=0)
                while True:
                    next_seq = self.data.last_executed_sequence + 1
                    entry = self.data.committed_log.get(next_seq)
                    if entry is None:
                        if next_seq <= max_committed_seq:
                            noop_request = self._make_noop_request(next_seq)
                            # NOOP requests have no phase
                            self.data.committed_log[next_seq] = {"request": noop_request, "phase": ""}
                            max_committed_seq = max(max_committed_seq, next_seq)
                            self.record_request_event(
                                "NOOP_BACKFILL_PLACEHOLDER",
                                noop_request,
                                sequence_number=next_seq,
                                extra={"reason": "gap_detected_triggering_catchup"},
                            )
                            self.data.log(
                                f"Gap detected at seq={next_seq}, backfilled placeholder, will attempt catch-up"
                            )
                            self.data.placeholder_sequences.add(next_seq)
                            needs_catchup = True
                            break
                        else:
                            break

                    request = entry.get("request") if isinstance(entry, dict) else entry
                    # Extract phase for 2PC support
                    phase = entry.get("phase", "") if isinstance(entry, dict) else ""

                    # DEBUG: Log what we retrieved
                    if request and hasattr(request, 'transaction'):
                        self.data.log(f"[TRACE] Executing seq={next_seq}: entry type={type(entry).__name__}, "
                                f"is_dict={isinstance(entry, dict)}, phase='{phase}', "
                                f"txn={request.transaction.sender_id}->{request.transaction.receiver_id}")
                    if request is None:
                        self.data.last_executed_sequence = next_seq
                        continue

                    is_noop = self._is_noop_request(request)
                    txn_key = None if is_noop else self.data.build_transaction_key(request)
                    processed_entry = (
                        self.data.processed_transactions.get(txn_key) if txn_key else None
                    )
                    verdict = (
                        processed_entry.get("verdict")
                        if processed_entry and processed_entry.get("verdict") is not None
                        else None
                    )

                    if verdict is None:
                        if is_noop:
                            verdict = "noop"
                        else:
                            # LOCK RETRY: If locks weren't acquired during ACCEPT, retry now
                            try:
                                sender_id = int(request.transaction.sender_id)
                                receiver_id = int(request.transaction.receiver_id)
                                amount = request.transaction.amount
                                timestamp = request.timestamp

                                # Generate deterministic txn_id (same as ACCEPT handler)
                                # For 2PC transactions, extract the embedded txn_id to ensure consistency
                                # with participant PREPARE/COMMIT/ABORT logic
                                client_id = request.client_id
                                if client_id.startswith("2PC_PREPARE_"):
                                    txn_id = client_id[len("2PC_PREPARE_"):]
                                elif client_id.startswith("2PC_COMMIT_"):
                                    txn_id = client_id[len("2PC_COMMIT_"):]
                                elif client_id.startswith("2PC_ABORT_"):
                                    txn_id = client_id[len("2PC_ABORT_"):]
                                else:
                                    # Non-2PC transaction: simple deterministic txn_id
                                    txn_id = f"{client_id}_{timestamp}"

                                # Check if this transaction needs locks and doesn't have them
                                sender_cluster = ClusterConfig.get_cluster_for_account(sender_id)
                                receiver_cluster = ClusterConfig.get_cluster_for_account(receiver_id)
                                accounts_to_lock = []
                                if sender_cluster == self.data.cluster_id:
                                    accounts_to_lock.append(sender_id)
                                if receiver_cluster == self.data.cluster_id and receiver_id != sender_id:
                                    accounts_to_lock.append(receiver_id)

                                if accounts_to_lock:
                                    # Check if locks already held (acquired during ACCEPT)
                                    locks_held = all(
                                        self.data.lock_manager.is_locked_by(acc, txn_id)
                                        for acc in accounts_to_lock
                                    )

                                    if not locks_held:
                                        # Locks not acquired during ACCEPT - retry with brief wait
                                        self.data.log(f"[LOCK RETRY] Attempting to acquire locks for {txn_id} at execution time")
                                        lock_acquired = False
                                        for attempt in range(20):  # Try for ~2 seconds
                                            lock_acquired = self.data.lock_manager.try_acquire_locks(
                                                accounts_to_lock, txn_id
                                            )
                                            if lock_acquired:
                                                self.data.log(f"[LOCK RETRY] Acquired locks for {txn_id} on attempt {attempt + 1}")

                                                # Now WAL log the before-state
                                                before_state = {}
                                                for account_id in accounts_to_lock:
                                                    balance = self.data._run_async(self.data.state_store.get_balance(account_id))
                                                    if balance is None:
                                                        balance = 10
                                                    before_state[account_id] = balance
                                                self.data.wal_manager.log_before_state(
                                                    txn_id, accounts_to_lock, before_state
                                                )
                                                self.data.log(f"[WAL] Logged before-state for {txn_id}: {before_state}")
                                                break
                                            time.sleep(0.1)

                                        if not lock_acquired:
                                            # Still can't get locks after retries - abort (lock conflict, not balance issue)
                                            lock_holder = None
                                            for acc in accounts_to_lock:
                                                holder = self.data.lock_manager.get_lock_holder(acc)
                                                if holder and holder != txn_id:
                                                    lock_holder = f"account {acc} locked by {holder}"
                                                    break
                                            self.data.log(f"[LOCK CONFLICT] Failed to acquire locks for {txn_id} after {attempt + 1} attempts ({lock_holder})")
                                            verdict = "aborted"
                            except (ValueError, AttributeError) as e:
                                # Not a valid transaction, skip lock retry
                                pass

                            # Execute transaction (if verdict not already set to failure)
                            if verdict is None:
                                # Pass full request for deterministic txn_id generation in 2PC
                                verdict = self.data.execute_transaction_sync(request.transaction, phase, request)

                            # LOCK RELEASE & WAL CLEANUP: Release locks and clear WAL after execution
                            # Generate same deterministic txn_id used in ACCEPT handler
                            try:
                                sender_id = int(request.transaction.sender_id)
                                receiver_id = int(request.transaction.receiver_id)
                                amount = request.transaction.amount
                                timestamp = request.timestamp
                                client_id = request.client_id

                                # Same logic as ACCEPT handler for txn_id generation
                                if client_id.startswith("2PC_PREPARE_"):
                                    txn_id = client_id[len("2PC_PREPARE_"):]
                                elif client_id.startswith("2PC_COMMIT_"):
                                    txn_id = client_id[len("2PC_COMMIT_"):]
                                elif client_id.startswith("2PC_ABORT_"):
                                    txn_id = client_id[len("2PC_ABORT_"):]
                                else:
                                    # Non-2PC: simple deterministic txn_id
                                    txn_id = f"{client_id}_{timestamp}"

                                # Clear WAL entry based on verdict
                                if verdict == "success":
                                    # Transaction succeeded - commit WAL
                                    self.data.wal_manager.commit(txn_id)
                                    self.data.log(
                                        f"[WAL] Committed (cleared) WAL entry for {txn_id}"
                                    )
                                else:
                                    # Transaction failed - rollback using WAL
                                    self.data.wal_manager.rollback(txn_id, self.data.state_store)
                                    self.data.log(
                                        f"[WAL] Rolled back WAL entry for {txn_id}"
                                    )

                                # Release locks for this transaction (CRITICAL: must happen for both success AND failure!)
                                # EXCEPT for 2pc_pending: coordinator must retain sender lock until COMMIT/ABORT
                                # EXCEPT for 2PC_PREPARE_: participant must retain receiver lock until COMMIT/ABORT
                                is_participant_prepare = client_id.startswith("2PC_PREPARE_")
                                if verdict != "2pc_pending" and not is_participant_prepare:
                                    self.data.lock_manager.release_all_transaction_locks(txn_id)
                                    self.data.log(
                                        f"[LOCK] Released locks for {txn_id} after execution (verdict={verdict})"
                                    )
                                else:
                                    reason = "coordinator 2pc_pending" if verdict == "2pc_pending" else "participant PREPARE"
                                    self.data.log(
                                        f"[LOCK] Retained locks for {txn_id} ({reason}, will release on COMMIT/ABORT)"
                                    )
                            except (ValueError, AttributeError):
                                # Not a valid transaction, skip lock release and WAL cleanup
                                pass
                        if verdict == "skip":
                            # Skip: do not cache result or send response; client will retry
                            self.data.log(f"[SKIP] Skipped txn {txn_key}, no response will be sent")
                        elif txn_key:
                            processed_entry = processed_entry or {}
                            processed_entry.setdefault(
                                "ballot",
                                {
                                    "term_id": self.data.current_ballot.term_id,
                                    "node_id": self.data.port,
                                },
                            )
                            processed_entry["verdict"] = verdict
                            processed_entry["sequence_number"] = next_seq
                            self.data.processed_transactions[txn_key] = processed_entry
                            self.data.placeholder_sequences.discard(next_seq)
                    elif processed_entry:
                        processed_entry["sequence_number"] = next_seq

                    self.data.last_executed_sequence = next_seq

                    self.record_request_event(
                        "EXECUTED_IN_ORDER",
                        request,
                        sequence_number=next_seq,
                        extra={"verdict": verdict, "is_noop": is_noop},
                    )
                    self.data.executed_sequences.add(next_seq)

                    # Checkpoint generation logic (leader only)
                    if self.data.is_leader and not self.data.is_failed and not is_noop:
                        self.data.commits_since_checkpoint += 1
                        if self.data.commits_since_checkpoint >= self.data.checkpoint_period:
                            self._generate_and_broadcast_checkpoint()

                    pending = self._pending_client_responses.pop(next_seq, None)
                    if pending and self.data.is_leader and not is_noop:
                        ballot_info = processed_entry.get("ballot") if processed_entry else None
                        if verdict == "skip":
                            # Skip responses: do not notify client; allow retry
                            continue
                        if verdict == "2pc_pending":
                            # 2PC PREPARE phase: response deferred until COMMIT/ABORT
                            # The async PREPARE handler will queue COMMIT or ABORT
                            continue
                        ballot = consensus_pb2.BallotNumber(
                            term_id=ballot_info.get("term_id", self.data.current_ballot.term_id)
                            if ballot_info
                            else self.data.current_ballot.term_id,
                            node_id=ballot_info.get("node_id", self.data.port)
                            if ballot_info
                            else self.data.port,
                        )
                        self.service_impl._send_response_to_client(
                            request, ballot, verdict, sequence_number=next_seq, note="committed"
                        )

                    if self.data.placeholder_sequences:
                        needs_catchup = True

            if needs_catchup and self.data.is_enabled and not self.data.is_failed:
                self._catch_up_from_cluster()
            else:
                break

    def _synchronize_next_sequence(self):
        max_committed = max(self.data.committed_log.keys(), default=0)
        max_accepted = max(self.data.accepted_proposals.keys(), default=0)
        self.data.next_sequence_number = max(
            self.data.next_sequence_number, max_committed + 1, max_accepted + 1
        )

    # ===== Client communication =====

    def get_client_stub(self):
        if self._client_stub is not None:
            return self._client_stub
        try:
            self._client_channel = grpc.insecure_channel("localhost:9001")
            # Wait for channel to be ready (with timeout)
            try:
                grpc.channel_ready_future(self._client_channel).result(timeout=1.0)
            except grpc.FutureTimeoutError:
                self.data.log("Client channel not ready after 1s timeout")
            self._client_stub = consensus_pb2_grpc.PaxosServiceStub(self._client_channel)
            return self._client_stub
        except Exception as exc:
            self.data.log(f"Failed to create client stub: {exc}")
            return None

    def close_client_stub(self):
        if self._client_channel is not None:
            try:
                self._client_channel.close()
            except Exception:
                pass
        self._client_channel = None
        self._client_stub = None

    # ===== Server lifecycle =====

    def start_server(self):
        try:
            self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=20))
            consensus_pb2_grpc.add_PaxosServiceServicer_to_server(
                self.service_impl, self.server
            )

            listen_addr = f"localhost:{self.data.port}"
            self.server.add_insecure_port(listen_addr)
            self.server.start()

            self.data.log(f"Paxos node started on port {self.data.port} (cluster {self.data.cluster_id})")

            self._request_worker = threading.Thread(
                target=self._process_queued_requests, daemon=True
            )
            self._request_worker.start()

            # Causal queue workers - multiple workers for true parallelism across clients
            # Each worker handles a subset of clients based on hash(client_id) % num_workers
            # This maintains per-client ordering while enabling cross-client parallelism
            self._causal_queue_workers = []
            for worker_id in range(self.data.causal_worker_count):
                worker = threading.Thread(
                    target=self._process_causal_queues,
                    args=(worker_id,),
                    daemon=True
                )
                worker.start()
                self._causal_queue_workers.append(worker)

            # Eventual queue workers - multiple workers pulling from single shared queue
            # No ordering guarantees, just parallel processing to avoid losing requests
            self._eventual_queue_workers = []
            for worker_id in range(self.data.eventual_worker_count):
                worker = threading.Thread(
                    target=self._process_eventual_queue,
                    args=(worker_id,),
                    daemon=True
                )
                worker.start()
                self._eventual_queue_workers.append(worker)

            threading.Thread(target=self._election_timer, daemon=True).start()
            threading.Thread(target=self._background_tasks, daemon=True).start()
            threading.Thread(target=self._periodic_state_save, daemon=True).start()

            if self.data.is_leader:
                self._ensure_heartbeat_thread()

            return True

        except Exception as e:
            self.data.log(f"Failed to start server: {e}")
            return False

    def stop_server(self):
        if self.server:
            self.data.log("Stopping Paxos node...")
            self.data.is_active = False
            self.data.save_state()

            # Close database connection
            try:
                self.data.state_store.close()
            except Exception as e:
                self.data.log(f"Error closing database: {e}")

            self.server.stop(grace=5)
        self.close_client_stub()

    def _background_tasks(self):
        while self.data.is_active:
            try:
                self.data.log(
                    f"Status: Leader={self.data.is_leader}, "
                    f"Committed={len(self.data.committed_log)}, "
                    f"Cluster={self.data.cluster_id}"
                )
            except Exception as e:
                self.data.log(f"Background task error: {e}")

            time.sleep(30)

    def _periodic_state_save(self):
        """Periodically save state to disk"""
        while self.data.is_active:
            try:
                self.data.save_state()
                time.sleep(60)
            except Exception as e:
                self.data.log(f"State save error: {e}")
                time.sleep(60)

    # ===== Leader heartbeat =====

    def _leader_heartbeat(self):
        # Exit loop immediately if node becomes disabled, failed, or inactive
        while self.data.is_active and self.data.is_leader and self.data.is_enabled and not self.data.is_failed:
            try:
                self.data._reset_leader_timer()
                heartbeat_msg = consensus_pb2.HeartbeatMessage()
                for port, stub in self.peer_stubs.items():
                    if port != self.data.port:
                        try:
                            stub.Heartbeat(heartbeat_msg)
                        except Exception as e:
                            self.data.log(f"Heartbeat to {port} failed: {e}")
                interval = max(self.data.leader_timeout / 2000.0, 0.05)
                time.sleep(interval)
            except Exception as e:
                self.data.log(f"Heartbeat error: {e}")
                time.sleep(1)

        # Log why we stopped
        if not self.data.is_enabled:
            self.data.log("[HEARTBEAT] Thread stopped: node disabled")
        elif self.data.is_failed:
            self.data.log("[HEARTBEAT] Thread stopped: node failed")
        elif not self.data.is_leader:
            self.data.log("[HEARTBEAT] Thread stopped: no longer leader")
        elif not self.data.is_active:
            self.data.log("[HEARTBEAT] Thread stopped: node inactive")

    def _ensure_heartbeat_thread(self):
        if self._heartbeat_thread is None or not self._heartbeat_thread.is_alive():
            self._heartbeat_thread = threading.Thread(
                target=self._leader_heartbeat, daemon=True
            )
            self._heartbeat_thread.start()

    # ===== Leader election =====

    def _election_timer(self):
        # Exit immediately if node is disabled, failed, or inactive
        while self.data.is_active and self.data.is_enabled and not self.data.is_failed:
            now = time.time()
            elapsed = (now - self.data.last_leader_msg) * 1000
            if elapsed >= self.data.leader_timeout:
                processed = False
                if self.data.deferred_prepare:
                    self._process_deferred_prepare()
                    processed = True

                time_since_own_prepare = now - self.data.last_prepare_time
                time_since_other_prepare = now - self.data.last_prepare_received

                can_send = time_since_own_prepare > self.data.election_cooldown
                recent_foreign_prepare = time_since_other_prepare <= self.data.election_cooldown

                if can_send and not processed and not recent_foreign_prepare:
                    self._start_prepare()
            time.sleep(0.01)

    def _start_prepare(self):
        if not self.data.is_enabled or self.data.is_failed:
            return
        self.data.last_prepare_time = time.time()
        b = self.data.current_ballot
        b.term_id += 1
        b.node_id = self.data.port
        self.data.current_ballot = b
        prepare_msg = consensus_pb2.PrepareMessage(ballot_number=b)
        for p, stub in self.peer_stubs.items():
            if p != self.data.port:
                try:
                    stub.Prepare(prepare_msg)
                except Exception as e:
                    self.data.log(f"Error sending PREPARE to {p}: {e}")
        self.data.log(f"Election: Sent PREPARE(term={b.term_id})")

    def send_promise(self, proposer_port, promise_tuples):
        try:
            accept_tuples = []
            for seq_num, (ballot, request, phase) in promise_tuples.items():
                accept_tuples.append(
                    consensus_pb2.AcceptTuple(
                        accept_num=ballot, accept_seq=seq_num, accept_val=request, phase=phase
                    )
                )

            promise_msg = consensus_pb2.PromiseMessage(
                ballot_number=self.data.promised_ballot,
                accept_tuples=accept_tuples,
                backup_node_id=self.data.port,
                checkpoint_sequence=self.data.latest_checkpoint_seq,
            )

            if proposer_port in self.peer_stubs:
                self.peer_stubs[proposer_port].Promise(promise_msg)
                self.data.log(f"Sent PROMISE to {proposer_port}")
        except Exception as e:
            self.data.log(f"Error sending PROMISE: {e}")

    # ===== Request processing =====

    def _process_queued_requests(self):
        import sys
        import queue
        print(f"[node_{self.data.port}] [DEBUG] Request processing thread STARTED, is_active={self.data.is_active}", file=sys.stderr, flush=True)
        self.data.log("[DEBUG] Request processing thread started")
        while self.data.is_active:
            try:
                request = self.data.client_request_queue.get(timeout=1)
                self.data.log(f"[DEBUG] Dequeued request: {request.client_id}")

                if not self.data.is_enabled:
                    self.data.log("Node disabled; dropping queued client request")
                    self.record_request_event("DROPPED_DISABLED", request)
                    self.data.client_request_queue.task_done()
                    continue
                if self.data.is_failed:
                    self.data.client_request_queue.put(request)
                    self.data.client_request_queue.task_done()
                    time.sleep(0.05)
                    continue

                txn_key = self.data.build_transaction_key(request)
                if txn_key and txn_key in self.data.processed_transactions:
                    cached = self.data.processed_transactions[txn_key]
                    self.data.pending_no_leader_requests.discard(txn_key)
                    self.data.record_request_event(
                        "SKIPPED_DUPLICATE_IN_QUEUE",
                        request,
                        extra={"verdict": cached.get("verdict")},
                    )
                    self.service_impl._respond_with_cached_result(request, cached)
                    self.data.client_request_queue.task_done()
                    continue

                self.data.log(f"[DEBUG] Processing request, is_leader={self.data.is_leader}")
                if self.data.is_leader:
                    self._handle_request_as_leader(request)
                else:
                    self._forward_request_to_leader(request)

                self.data.client_request_queue.task_done()
            except queue.Empty:
                # Normal timeout - queue is empty, just continue
                continue
            except Exception as e:
                import traceback
                self.data.log(f"[ERROR] Exception in request processing loop: {e}")
                self.data.log(f"[ERROR] Traceback: {traceback.format_exc()}")
                continue

    def _process_causal_queues(self, worker_id: int):
        import sys
        num_workers = self.data.causal_worker_count
        print(f"[node_{self.data.port}] [CAUSAL] Worker {worker_id}/{num_workers} STARTED", file=sys.stderr, flush=True)
        self.data.log(f"[CAUSAL] Worker {worker_id}/{num_workers} started")

        while self.data.is_active:
            try:
                # Dequeue request for this worker's assigned clients
                request, client_id = self._dequeue_causal_request(worker_id, timeout=0.1)

                if request is None:
                    continue  # No work for this worker, loop will retry

                self.data.log(f"[CAUSAL] Worker {worker_id} dequeued request: {client_id}")

                # Check disabled state - drop request (like linearizable)
                if not self.data.is_enabled:
                    self.data.log(f"[CAUSAL] Node disabled; dropping queued request for {client_id}")
                    self.data.record_request_event("CAUSAL_DROPPED_DISABLED", request)
                    self._cleanup_empty_causal_queue(client_id)
                    continue

                # Check failed state - re-queue and wait (like linearizable)
                if self.data.is_failed:
                    self._enqueue_causal_request(request)
                    self._cleanup_empty_causal_queue(client_id)
                    time.sleep(0.05)
                    continue

                # Deduplication check (like linearizable)
                txn_key = self.data.build_transaction_key(request)
                if txn_key and txn_key in self.data.processed_transactions:
                    cached = self.data.processed_transactions[txn_key]
                    self.data.record_request_event(
                        "CAUSAL_SKIPPED_DUPLICATE",
                        request,
                        extra={"verdict": cached.get("verdict")},
                    )
                    self.data.log(f"[CAUSAL] Skipping duplicate {txn_key}")
                    self.service_impl._respond_with_cached_result(request, cached)
                    self._cleanup_empty_causal_queue(client_id)
                    continue

                # Route based on leader status (like linearizable)
                self.data.log(f"[CAUSAL] Worker {worker_id} processing, is_leader={self.data.is_leader}")
                if self.data.is_leader:
                    self._handle_causal_request_as_leader(request)
                else:
                    self._forward_causal_request_to_leader(request)

                self._cleanup_empty_causal_queue(client_id)

            except Exception as e:
                import traceback
                self.data.log(f"[CAUSAL] Worker {worker_id} error: {e}")
                self.data.log(f"[CAUSAL] Traceback: {traceback.format_exc()}")
                time.sleep(0.1)

    def _dequeue_causal_request(self, worker_id: int, timeout: float = 0.1):
        num_workers = self.data.causal_worker_count

        # Get list of clients assigned to THIS worker (hash-based partitioning)
        with self.data.causal_pending_lock:
            my_client_ids = [
                cid for cid in self.data.causal_pending_requests.keys()
                if hash(cid) % num_workers == worker_id
            ]

        if not my_client_ids:
            time.sleep(timeout)
            return None, None

        # Try to dequeue from one of my assigned clients
        for client_id in my_client_ids:
            client_lock = self.service_impl._get_causal_client_lock(client_id)

            with client_lock:
                with self.data.causal_pending_lock:
                    queue = self.data.causal_pending_requests.get(client_id)

                if queue:
                    try:
                        request = queue.popleft()
                        return request, client_id
                    except IndexError:
                        continue  # Queue emptied by another thread

        time.sleep(timeout)
        return None, None

    def _enqueue_causal_request(self, request):
        """Re-enqueue a causal request (e.g., when node is failed)."""
        import collections
        client_id = request.client_id
        client_lock = self.service_impl._get_causal_client_lock(client_id)

        with client_lock:
            with self.data.causal_pending_lock:
                if client_id not in self.data.causal_pending_requests:
                    self.data.causal_pending_requests[client_id] = collections.deque()
                # Re-add to front (it was already being processed)
                self.data.causal_pending_requests[client_id].appendleft(request)

    def _cleanup_empty_causal_queue(self, client_id: str):
        """Clean up empty per-client queue to prevent memory leaks."""
        with self.data.causal_pending_lock:
            if client_id in self.data.causal_pending_requests:
                if len(self.data.causal_pending_requests[client_id]) == 0:
                    del self.data.causal_pending_requests[client_id]
                    # Also clean up the per-client lock if queue is gone
                    with self.data.causal_locks_lock:
                        if client_id in self.data.causal_client_locks:
                            del self.data.causal_client_locks[client_id]

    def _process_eventual_queue(self, worker_id: int):
        num_workers = self.data.eventual_worker_count
        self.data.log(f"[EVENTUAL] Worker {worker_id}/{num_workers} started")

        while self.data.is_active:
            try:
                # Blocking get with timeout to allow checking is_active
                try:
                    request = self.data.eventual_pending_queue.get(timeout=0.5)
                except QueueEmpty:
                    continue

                self.data.log(f"[EVENTUAL] Worker {worker_id} dequeued request: {request.client_id}")

                # Check if we're leader
                if self.data.is_leader:
                    self.data.log(f"[EVENTUAL] Worker {worker_id} processing as leader")
                    self.service_impl._handle_eventual_request(request)
                else:
                    # Not leader - forward to known leader or re-queue if no leader
                    leader_port = self.data.known_leader_port
                    if leader_port:
                        self.data.log(f"[EVENTUAL] Worker {worker_id} forwarding to leader {leader_port}")
                        self._forward_request_to_leader(request)
                    else:
                        # No leader known - re-queue for later
                        self.data.log(f"[EVENTUAL] Worker {worker_id} re-queuing (no leader)")
                        self.data.eventual_pending_queue.put(request)
                        time.sleep(0.1)  # Brief delay to avoid tight loop

                # Mark task as done
                self.data.eventual_pending_queue.task_done()

            except Exception as e:
                self.data.log(f"[EVENTUAL] Worker {worker_id} error: {e}")
                time.sleep(0.1)

    def _handle_causal_request_as_leader(self, request):
        """Handle causal request as leader - mirrors _handle_request_as_leader pattern."""
        client_id = request.client_id
        self.data.log(f"[CAUSAL] _handle_causal_request_as_leader called for {client_id}")

        if not self.data.is_enabled:
            self.data.log("[CAUSAL] Early return: node disabled")
            return
        if self.data.is_failed:
            self.data.log("[CAUSAL] Early return: node failed")
            return

        # Deduplication check (double-check in case of race)
        txn_key = self.data.build_transaction_key(request)
        if txn_key and txn_key in self.data.processed_transactions:
            cached = self.data.processed_transactions[txn_key]
            self.data.record_request_event(
                "CAUSAL_LEADER_DUPLICATE_DROPPED",
                request,
                extra={"verdict": cached.get("verdict")},
            )
            self.service_impl._respond_with_cached_result(request, cached)
            return

        self.data._reset_leader_timer()

        # Process via service impl's causal handler
        # This handles: quorum check, execute, respond, async replicate
        self.service_impl._handle_causal_request(request)

    def _forward_causal_request_to_leader(self, request):
        """Forward causal request to leader - mirrors _forward_request_to_leader pattern."""
        client_id = request.client_id

        if not self.data.is_enabled:
            self.data.log(f"[CAUSAL] Node disabled; not forwarding request for {client_id}")
            self.data.record_request_event("CAUSAL_FORWARD_SKIPPED_DISABLED", request)
            return

        if self.data.known_leader_port and self.data.known_leader_port in self.peer_stubs:
            try:
                stub = self.peer_stubs[self.data.known_leader_port]
                stub.Request(request)
                self.data.record_request_event(
                    "CAUSAL_FORWARDED_TO_LEADER",
                    request,
                    extra={"leader_port": self.data.known_leader_port},
                )
                self.data.log(f"[CAUSAL] Forwarded request to leader {self.data.known_leader_port} for {client_id}")
            except Exception as e:
                self.data.log(f"[CAUSAL] Failed to forward to leader: {e}, re-queueing")
                self._enqueue_causal_request(request)
        else:
            # No known leader - re-queue for later processing
            self._enqueue_causal_request(request)
            self.data.log(f"[CAUSAL] No known leader, re-queued request for {client_id}")

    def _determine_transaction_phase(self, request):
        try:
            # Check if this is a 2PC phase marker in client_id
            client_id = getattr(request, 'client_id', '')
            transaction = request.transaction
            sender_id = transaction.sender_id
            receiver_id = transaction.receiver_id

            self.data.log(f"[TRACE] _determine_transaction_phase: {sender_id}->{receiver_id}, client_id='{client_id}'")

            if client_id.startswith("2PC_COMMIT_"):
                self.data.log(f"[TRACE] Phase determined: COMMIT (from client_id)")
                return "C"
            elif client_id.startswith("2PC_ABORT_"):
                self.data.log(f"[TRACE] Phase determined: ABORT (from client_id)")
                return "A"
            elif client_id.startswith("2PC_PREPARE_"):
                self.data.log(f"[TRACE] Phase determined: PREPARE (from client_id)")
                return "P"

            # Otherwise, check if it's a cross-shard transaction (implies PREPARE)
            is_cross_shard = ClusterConfig.is_cross_shard_transaction(
                transaction.sender_id,
                transaction.receiver_id
            )
            # Cross-shard transactions without explicit phase marker default to PREPARE
            phase = "P" if is_cross_shard else ""
            self.data.log(f"[TRACE] Phase determined: {'PREPARE (cross-shard)' if is_cross_shard else 'INTRA-SHARD'}")
            return phase
        except Exception as e:
            self.data.log(f"[TRACE] Phase determination error: {e}, defaulting to intra-shard")
            return ""

    def _inject_2pc_request_directly(self, request):
        self.data.log(f"[DIRECT INJECT] Injecting {request.client_id} directly into leader processing")

        if not self.data.is_leader:
            self.data.log(f"[DIRECT INJECT] Not leader, cannot inject {request.client_id}")
            return False

        if not self.data.is_enabled or self.data.is_failed:
            self.data.log(f"[DIRECT INJECT] Node disabled/failed, cannot inject {request.client_id}")
            return False

        # Directly call _handle_request_as_leader in a separate thread
        # to avoid blocking the caller
        def inject_worker():
            try:
                self._handle_request_as_leader(request)
                self.data.log(f"[DIRECT INJECT] Successfully processed {request.client_id}")
            except Exception as e:
                self.data.log(f"[DIRECT INJECT] Error processing {request.client_id}: {e}")

        thread = threading.Thread(target=inject_worker, daemon=True)
        thread.start()
        return True

    def _handle_request_as_leader(self, request):
        self.data.log(f"[DEBUG] _handle_request_as_leader called for {request.client_id}")
        if not self.data.is_enabled:
            self.data.log("[DEBUG] Early return: node disabled")
            self.data.log("Node disabled; cannot handle leader request")
            return
        if self.data.is_failed:
            self.data.log("[DEBUG] Early return: node failed")
            self.data.log("Node in fail-stop mode; cannot handle leader request")
            return
        txn_key = self.data.build_transaction_key(request)
        self.data.log(f"[DEBUG] txn_key={txn_key}, in processed? {txn_key in self.data.processed_transactions if txn_key else 'N/A'}")
        if txn_key and txn_key in self.data.processed_transactions:
            self.data.log(f"[DEBUG] Early return: duplicate transaction {txn_key}")
            cached = self.data.processed_transactions[txn_key]
            self.data.record_request_event(
                "LEADER_DUPLICATE_DROPPED",
                request,
                extra={"verdict": cached.get("verdict")},
            )
            self.service_impl._respond_with_cached_result(request, cached)
            return

        self.data.log(f"[DEBUG] Passed all early returns, assigning sequence number")
        self.data._reset_leader_timer()
        if txn_key:
            self.data.pending_no_leader_requests.discard(txn_key)

        seq_num = self.data.next_sequence_number
        self.data.next_sequence_number += 1

        # Determine phase for 2PC transactions
        phase = self._determine_transaction_phase(request)
        self.data.accepted_proposals[seq_num] = (self.data.current_ballot, request, phase)

        self.data.record_request_event(
            "LEADER_ASSIGNED_SEQUENCE",
            request,
            sequence_number=seq_num,
            extra={"ballot_term": self.data.current_ballot.term_id},
        )
        self.data.log(
            f"Leader assigning seq={seq_num} to {request.client_id} ({self.data.format_request_context(request)})"
        )

        self._send_accept_to_backups(seq_num, request)

    def _send_accept_to_backups(self, seq_num, request):
        if not self.data.is_enabled:
            return
        if self.data.is_failed:
            return

        # Get phase from accepted_proposals (stored as 3-tuple)
        phase = ''
        if seq_num in self.data.accepted_proposals:
            _, _, phase = self.data.accepted_proposals[seq_num]

        accept_msg = consensus_pb2.AcceptMessage(
            ballot_number=self.data.current_ballot,
            sequence_number=seq_num,
            message=request,
            phase=phase
        )

        for port, stub in self.peer_stubs.items():
            if port != self.data.port:
                try:
                    stub.Accept(accept_msg)
                except Exception as e:
                    self.data.log(f"Error sending ACCEPT to {port}: {e}")

        self.data.record_request_event(
            "ACCEPT_BROADCAST",
            request,
            sequence_number=seq_num,
            extra={"ballot_term": self.data.current_ballot.term_id},
        )
        self.data.log(
            f"Sent ACCEPT for seq={seq_num} to backups ({self.data.format_request_context(request)})"
        )

    def _forward_request_to_leader(self, request):
        if not self.data.is_enabled:
            self.data.log("Node disabled; not forwarding request to leader")
            self.record_request_event("FORWARD_SKIPPED_DISABLED", request)
            return
        if (
            self.data.known_leader_port
            and self.data.known_leader_port in self.peer_stubs
        ):
            try:
                stub = self.peer_stubs[self.data.known_leader_port]
                stub.Request(request)
                req_key = self.data.build_transaction_key(request)
                if req_key:
                    self.data.pending_no_leader_requests.discard(req_key)
                self.data.record_request_event(
                    "FORWARDED_TO_LEADER",
                    request,
                    extra={"leader_port": self.data.known_leader_port},
                )
                self.data.log(
                    f"Forwarded request to leader {self.data.known_leader_port} ({self.data.format_request_context(request)})"
                )
            except Exception as e:
                self.data.log(f"Failed to forward to leader: {e}")
        else:
            self.data.client_request_queue.put(request)
            req_key = self.data.build_transaction_key(request)
            if req_key:
                if req_key not in self.data.pending_no_leader_requests:
                    self.data.pending_no_leader_requests.add(req_key)
                    self.data.record_request_event("REQUEUED_NO_LEADER", request)
                    self.data.log(
                        f"No known leader, re-queued request ({self.data.format_request_context(request)})"
                    )
            else:
                self.data.record_request_event("REQUEUED_NO_LEADER", request)
                self.data.log("No known leader, re-queued request")
            time.sleep(0.05)

    # ===== Leader/backup transitions =====

    def _become_leader(self):
        if not self.data.is_enabled:
            self.data.log("Node disabled; ignoring leader transition")
            return
        self.data.is_leader = True
        self.data.known_leader_port = self.data.port
        self.data._reset_leader_timer()
        self.data.promises_received.clear()
        self.data.accepts_received.clear()
        self.data.pending_no_leader_requests.clear()
        self._pending_client_responses.clear()
        self._synchronize_next_sequence()
        self.data.log("*** BECAME LEADER; cleared old promises/accepts ***")
        self._ensure_heartbeat_thread()

        self._process_pending_requests_as_new_leader()

        # Process any 2PC requests that were queued during election
        self.data.process_pending_2pc_requests()

    def _become_backup(self, new_leader_port):
        """Called when this node learns of a new leader."""
        self.data.is_leader = False
        self.data.known_leader_port = new_leader_port
        self.data._reset_leader_timer()
        self.data.promises_received.clear()
        self.data.accepts_received.clear()
        self.data.pending_no_leader_requests.clear()
        self._pending_client_responses.clear()
        self.data.log(
            f"*** BECAME BACKUP under {new_leader_port}; cleared old promises/accepts ***"
        )

        # Process any 2PC requests that were queued during election
        # They will now be relayed to the new known leader
        self.data.process_pending_2pc_requests()

    def _process_pending_requests_as_new_leader(self):
        pending_count = self.data.client_request_queue.qsize()
        self.data.log(f"Processing {pending_count} pending requests as new leader")

    # ===== Catch-up logic =====

    def _catch_up_from_cluster(self):
        if self._catchup_in_progress:
            return

        candidates = []
        if self.data.known_leader_port:
            candidates.append(self.data.known_leader_port)
        candidates.extend(self.data.other_node_ports)
        candidates = [port for port in candidates if port != self.data.port]
        if not candidates:
            return

        deadline = time.time() + 5.0
        self._catchup_in_progress = True

        try:
            while True:
                start_seq = self._determine_catchup_start()
                if start_seq is None:
                    return

                if time.time() >= deadline:
                    return

                updated = False
                for port in candidates:
                    stub = self._get_peer_stub(port)
                    if stub is None:
                        continue
                    try:
                        response = stub.CatchUp(
                            consensus_pb2.CatchUpRequest(
                                start_sequence=start_seq, requester_port=self.data.port
                            ),
                            timeout=1.0,
                        )
                    except Exception:
                        continue

                    if not response.entries:
                        continue

                    if self._merge_catchup_entries(response.entries, source_port=port):
                        updated = True

                if not updated:
                    return
        finally:
            self._catchup_in_progress = False

    def _send_new_view(self, term, collected_accept_tuples, checkpoint_sequences=None):
        if not self.data.is_enabled:
            self.data.log("Node disabled; skipping NEW-VIEW broadcast")
            return
        if self.data.is_failed:
            self.data.log("Node in fail-stop mode; skipping NEW-VIEW broadcast")
            return
        ballot = consensus_pb2.BallotNumber(term_id=term[0], node_id=term[1])

        # Update current_ballot to the election term BEFORE becoming leader
        self.data.current_ballot = ballot

        accept_log = self._build_accept_log(collected_accept_tuples, ballot)

        max_checkpoint_seq = max(checkpoint_sequences) if checkpoint_sequences else 0

        new_view_msg = consensus_pb2.NewViewMessage(
            ballot_number=ballot,
            accepted_messages=accept_log,
            checkpoint_sequence=max_checkpoint_seq
        )

        accepted_summary = []
        raw_accepted_messages = []  # Full raw payload for each AcceptedMessage
        for msg in accept_log:
            summary = {
                "sequence_number": msg.sequence_number,
                "client_id": msg.message.client_id if msg.message else None,
                "sender": (
                    msg.message.transaction.sender_id
                    if msg.message and msg.message.transaction
                    else None
                ),
                "receiver": (
                    msg.message.transaction.receiver_id
                    if msg.message and msg.message.transaction
                    else None
                ),
                "amount": (
                    msg.message.transaction.amount
                    if msg.message and msg.message.transaction
                    else None
                ),
                "accept_ballot_term": (
                    msg.ballot_number.term_id if msg.ballot_number else None
                ),
                "accept_ballot_node": (
                    msg.ballot_number.node_id if msg.ballot_number else None
                ),
            }
            accepted_summary.append(summary)

            # Build raw payload with ALL protobuf fields
            raw_msg = {
                "ballot_number": {
                    "term_id": msg.ballot_number.term_id if msg.ballot_number else None,
                    "node_id": msg.ballot_number.node_id if msg.ballot_number else None,
                },
                "sequence_number": msg.sequence_number,
                "backup_node_id": msg.backup_node_id,
                "phase": msg.phase,
                "message": None,
            }
            if msg.message:
                raw_msg["message"] = {
                    "client_id": msg.message.client_id,
                    "timestamp": msg.message.timestamp,
                    "transaction": None,
                }
                if msg.message.transaction:
                    raw_msg["message"]["transaction"] = {
                        "sender_id": msg.message.transaction.sender_id,
                        "receiver_id": msg.message.transaction.receiver_id,
                        "amount": msg.message.transaction.amount,
                    }
            raw_accepted_messages.append(raw_msg)

        self.record_request_event(
            "NEW_VIEW_SENT",
            extra={
                "ballot_term": ballot.term_id,
                "ballot_node": ballot.node_id,
                "accepted_messages": accepted_summary,
                "checkpoint_sequence": max_checkpoint_seq,
                "raw_payload": {
                    "ballot_number": {
                        "term_id": ballot.term_id,
                        "node_id": ballot.node_id,
                    },
                    "checkpoint_sequence": max_checkpoint_seq,
                    "accepted_messages": raw_accepted_messages,
                },
            },
        )

        for port, stub in self.peer_stubs.items():
            try:
                stub.NewView(new_view_msg)
                self.data.log(f"Sent NEW-VIEW to {port}")
            except Exception as e:
                self.data.log(f"Error sending NEW-VIEW to {port}: {e}")

        self._become_leader()

    def _build_accept_log(self, collected_tuples, current_ballot):
        seq_to_best = {}
        max_seq_seen = 0

        for accept_tuple in collected_tuples:
            seq = accept_tuple.accept_seq
            ballot = accept_tuple.accept_num

            max_seq_seen = max(max_seq_seen, seq)

            if seq not in seq_to_best or self._is_higher_ballot(ballot, seq_to_best[seq].accept_num):
                seq_to_best[seq] = accept_tuple

        self.data.next_sequence_number = max(self.data.next_sequence_number, max_seq_seen + 1)

        accepted_log = []

        for seq in range(1, max_seq_seen + 1):
            if seq in seq_to_best:
                original_tuple = seq_to_best[seq]
                # Get phase from accept_tuple (default to empty if not present)
                phase = getattr(original_tuple, 'phase', '')
                accepted_msg = consensus_pb2.AcceptedMessage(
                    ballot_number=current_ballot,
                    sequence_number=seq,
                    message=original_tuple.accept_val,
                    backup_node_id=self.data.port,
                    phase=phase
                )
            else:
                if not self.data.client_request_queue.empty():
                    request = self.data.client_request_queue.get()
                else:
                    request = self._make_noop_request(seq)
                    self.record_request_event(
                        "NOOP_INSERTED",
                        request,
                        sequence_number=seq,
                        extra={"reason": "new_view_gap"},
                    )
                    self.data.log(
                        f"Inserting NO-OP for gap at seq={seq} during NEW-VIEW"
                    )
                accepted_msg = consensus_pb2.AcceptedMessage(
                    ballot_number=current_ballot,
                    sequence_number=seq,
                    message=request,
                    backup_node_id=self.data.port,
                    phase=""  # NOOP/gap-filling requests have no phase
                )

            accepted_log.append(accepted_msg)

        while not self.data.client_request_queue.empty():
            request = self.data.client_request_queue.get()
            seq = self.data.next_sequence_number
            self.data.next_sequence_number += 1

            accepted_msg = consensus_pb2.AcceptedMessage(
                ballot_number=current_ballot,
                sequence_number=seq,
                message=request,
                backup_node_id=self.data.port
            )
            accepted_log.append(accepted_msg)

        highest_seq_for_key = {}
        for msg in accepted_log:
            req = msg.message
            if self._is_noop_request(req):
                continue
            key = self.data.build_transaction_key(req)
            if not key:
                continue
            prev = highest_seq_for_key.get(key)
            if prev is None or msg.sequence_number > prev:
                highest_seq_for_key[key] = msg.sequence_number

        deduped_log = []
        for msg in accepted_log:
            req = msg.message
            if self._is_noop_request(req):
                deduped_log.append(msg)
                continue

            key = self.data.build_transaction_key(req)
            keep_seq = highest_seq_for_key.get(key)
            if key and keep_seq is not None and msg.sequence_number < keep_seq:
                noop_req = self._make_noop_request(msg.sequence_number)
                deduped_msg = consensus_pb2.AcceptedMessage(
                    ballot_number=msg.ballot_number,
                    sequence_number=msg.sequence_number,
                    message=noop_req,
                    backup_node_id=self.data.port,
                )
                self.record_request_event(
                    "NOOP_DUPLICATE_COLLAPSE",
                    noop_req,
                    sequence_number=msg.sequence_number,
                    extra={"original_key": key, "kept_at": keep_seq},
                )
                self.data.log(
                    f"Collapsed duplicate request {key} at seq={msg.sequence_number}; kept highest seq={keep_seq}"
                )
                self.data.placeholder_sequences.add(msg.sequence_number)
                deduped_log.append(deduped_msg)
            else:
                deduped_log.append(msg)

        return deduped_log

    def _determine_catchup_start(self):
        max_committed = max(self.data.committed_log.keys(), default=0)
        upper_bound = max(max_committed, self.data.last_executed_sequence)

        for seq in sorted(self.data.placeholder_sequences):
            if seq <= upper_bound:
                return seq

        for seq in range(1, upper_bound + 1):
            entry = self.data.committed_log.get(seq)
            message = (
                entry.get("request") if isinstance(entry, dict) else entry
            )
            if message is None:
                return seq
            if self._is_noop_request(message):
                return seq

        return None

    def _merge_catchup_entries(self, entries, source_port=None):
        updated = False
        reexecute = []

        for entry in entries:
            seq = entry.sequence_number
            message = entry.message
            if message is None:
                continue

            existing = self.data.committed_log.get(seq)
            existing_msg = (
                existing.get("request") if isinstance(existing, dict) else existing
            )

            if existing_msg is not None:
                if self._requests_equal(existing_msg, message):
                    self.data.placeholder_sequences.discard(seq)
                    continue
                if not self._is_noop_request(existing_msg):
                    continue

            # Get phase from accepted_proposals if available during catch-up
            phase = ''
            if seq in self.data.accepted_proposals:
                _, _, phase = self.data.accepted_proposals[seq]

            # Store as dict with request and phase for 2PC support
            self.data.committed_log[seq] = {"request": message, "phase": phase}
            updated = True
            self.data.placeholder_sequences.discard(seq)

            if source_port is not None:
                self.record_request_event(
                    "CATCHUP_ENTRY_APPLIED",
                    message,
                    sequence_number=seq,
                    extra={"source_port": source_port},
                )

            if seq <= self.data.last_executed_sequence:
                reexecute.append((seq, message))

        if reexecute:
            self._replay_catchup_sequences(reexecute)

        if updated:
            self._synchronize_next_sequence()

        return updated

    def _replay_catchup_sequences(self, sequences):
        for seq, request in sorted(sequences):
            if request is None or self._is_noop_request(request):
                continue

            txn_key = self.data.build_transaction_key(request)
            processed_entry = (
                self.data.processed_transactions.get(txn_key) if txn_key else None
            )

            if processed_entry and processed_entry.get("verdict") is not None:
                continue

            # Pass full request for deterministic txn_id (important for 2PC transactions)
            verdict = self.data.execute_transaction_sync(request.transaction, "", request)

            if txn_key:
                entry = processed_entry or {}
                entry.setdefault(
                    "ballot",
                    {
                        "term_id": self.data.current_ballot.term_id,
                        "node_id": self.data.port,
                    },
                )
                entry["verdict"] = verdict
                entry["sequence_number"] = seq
                self.data.processed_transactions[txn_key] = entry

            self.record_request_event(
                "CATCHUP_REPLAY_EXECUTED",
                request,
                sequence_number=seq,
                extra={"verdict": verdict},
            )

    def _get_peer_stub(self, port):
        if port == self.data.port:
            return None
        stub = self.peer_stubs.get(port)
        if stub is None:
            try:
                channel = grpc.insecure_channel(f"localhost:{port}")
                stub = consensus_pb2_grpc.PaxosServiceStub(channel)

                # CRITICAL: Only cache stub if port is in same cluster
                # This prevents cross-cluster port pollution in peer_stubs
                same_cluster_ports = set(self.data.other_node_ports) | {self.data.port}
                if port in same_cluster_ports:
                    self.peer_stubs[port] = stub
                else:
                    # Cross-cluster port - return temporary stub without caching
                    self.data.log(f"WARNING: _get_peer_stub called with cross-cluster port {port} - returning temporary stub")
            except Exception as exc:
                self.data.log(f"Failed to create stub for peer {port}: {exc}")
                return None
        return stub

    def _requests_equal(self, a, b):
        if a is b:
            return True
        if a is None or b is None:
            return False
        if a.client_id != b.client_id:
            return False
        if a.timestamp != b.timestamp:
            return False
        tx_a = getattr(a, "transaction", None)
        tx_b = getattr(b, "transaction", None)
        if tx_a is None and tx_b is None:
            return True
        if tx_a is None or tx_b is None:
            return False
        return (
            tx_a.sender_id == tx_b.sender_id
            and tx_a.receiver_id == tx_b.receiver_id
            and tx_a.amount == tx_b.amount
        )

    # ===== Helper functions =====

    def _promise_ballot(self, ballot):
        if not self.data.is_enabled or self.data.is_failed:
            return
        promised = consensus_pb2.BallotNumber(
            term_id=ballot.term_id, node_id=ballot.node_id
        )
        self.data.promised_ballot = promised
        self.data._reset_leader_timer()

        if self.data.current_ballot.term_id < promised.term_id:
            self.data.current_ballot.term_id = promised.term_id

        proposer_port = promised.node_id
        promise_tuples = self.data.accepted_proposals
        self.send_promise(proposer_port, promise_tuples)
        self.data.log(f"Promised to term {promised.term_id}.{promised.node_id}")

    def _is_higher_ballot(self, a: consensus_pb2.BallotNumber, b: consensus_pb2.BallotNumber) -> bool:
        if b is None:
            return True
        if a.term_id != b.term_id:
            return a.term_id > b.term_id
        return a.node_id > b.node_id

    def _is_same_ballot(self, a: consensus_pb2.BallotNumber, b: consensus_pb2.BallotNumber) -> bool:
        return b is not None and a.term_id == b.term_id and a.node_id == b.node_id

    def _leader_timer_expired(self):
        elapsed_ms = (time.time() - self.data.last_leader_msg) * 1000
        return elapsed_ms >= self.data.leader_timeout

    def _process_deferred_prepare(self):
        if not self.data.deferred_prepare:
            return

        ballot = self.data.deferred_prepare
        self.data.deferred_prepare = None

        if self.data.promised_ballot and not self._is_higher_ballot(
            ballot, self.data.promised_ballot
        ):
            return

        self._promise_ballot(ballot)
        self.data.log(
            f"Timer expired; processed deferred PREPARE for "
            f"{ballot.term_id}.{ballot.node_id}"
        )


def main():
    """Main entry point with cluster support"""
    parser = argparse.ArgumentParser(description="Paxos Node Server with 2PC and PostgreSQL")
    parser.add_argument("--port", type=int, required=True, help="Port number for this node")
    parser.add_argument("--cluster", type=int, help="Cluster ID (1-3), auto-detected if not specified")
    parser.add_argument("--checkpoint-period", type=int, default=CHECKPOINT_PERIOD,
                        help=f"Number of commits between checkpoints (default: {CHECKPOINT_PERIOD})")
    parser.add_argument("--enable-log-trimming", action="store_true",
                        help="Enable log trimming after checkpoints (default: disabled)")
    parser.add_argument("--db-host", type=str, default="localhost", help="PostgreSQL host")
    parser.add_argument("--db-port", type=int, default=5432, help="PostgreSQL port")
    parser.add_argument("--db-user", type=str, default="postgres", help="PostgreSQL user")
    parser.add_argument("--db-password", type=str, default="postgres", help="PostgreSQL password")

    args = parser.parse_args()

    # Determine cluster ID from port or use provided value
    if args.cluster:
        cluster_id = args.cluster
    else:
        cluster_id = ClusterConfig.get_cluster_for_port(args.port)
        if cluster_id is None:
            print(f"Error: Cannot determine cluster for port {args.port}")
            print(f"Valid ports: {ClusterConfig.get_all_ports()}")
            sys.exit(1)

    # Get other node ports in the same cluster
    cluster_ports = ClusterConfig.get_cluster_ports(cluster_id)
    other_ports = [p for p in cluster_ports if p != args.port]

    # Get numeric node ID (1-9) from port
    numeric_node_id = ClusterConfig.PORT_TO_NODE[args.port]
    node_id = f"node_{args.port}"

    # Determine database name using numeric node ID
    db_name = ClusterConfig.get_database_name(numeric_node_id)

    # Database configuration
    db_config = {
        'host': args.db_host,
        'port': args.db_port,
        'database': db_name,
        'user': args.db_user,
        'password': args.db_password
    }

    print(f"Starting Paxos node:")
    print(f"  Node ID: {node_id}")
    print(f"  Port: {args.port}")
    print(f"  Cluster: {cluster_id}")
    print(f"  Database: {db_name}")
    print(f"  Cluster peers: {other_ports}")

    # Create and start Paxos node
    node = StableLeaderPaxosNode(
        node_id=node_id,
        port=args.port,
        cluster_id=cluster_id,
        other_node_ports=other_ports,
        leader_port=None,
        checkpoint_period=args.checkpoint_period,
        enable_log_trimming=args.enable_log_trimming,
        db_config=db_config
    )

    if node.start_server():
        try:
            print(
                f"[{node_id}] Paxos node running on port {args.port} (cluster {cluster_id}). "
                f"Press Ctrl+C to stop."
            )
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print(f"\n[{node_id}] Shutting down...")
            node.stop_server()
    else:
        print(f"[{node_id}] Failed to start Paxos node")
        sys.exit(1)


if __name__ == "__main__":
    main()
