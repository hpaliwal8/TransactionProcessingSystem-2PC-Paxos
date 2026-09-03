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
        self.max_committed_seq = 0  # kept in step with committed_log (avoids O(n) max())
        self.gap_seen_at = {}  # seq -> when a gap below max_committed_seq was first noticed
        self.seq_txn_key = {}  # seq -> transaction key (avoids rebuilding it at every stage)
        self.next_sequence_number = 1
        self.last_executed_sequence = 0
        self.executed_sequences = set()
        self.placeholder_sequences = set()
        self.current_set_number = 0
        self.fail_hold_set = None
        # Election timeout (ms). The designated initial leader of each cluster
        # (n1/n4/n7) starts with a short timeout and everyone else with a long one
        # so the first election is deterministic; settle_election_timeout() restores
        # the normal 400-700 ms range once a leader is established.
        self.is_designated_initial_leader = ClusterConfig.get_leader_port(cluster_id) == port
        self.election_timeout_settled = False
        if self.is_designated_initial_leader:
            self.leader_timeout = 150.0
        else:
            self.leader_timeout = random.uniform(1200, 1600)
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
        self.request_log_file = os.path.join(self.data_dir, "request_log.jsonl")
        self.checkpoint_file = os.path.join(self.data_dir, "checkpoint.json")

        # Both logs are kept open and block-buffered; they are flushed at most every
        # LOG_FLUSH_INTERVAL seconds (and immediately on NEW-VIEW events). Rewriting a
        # growing JSON array per event and reopening the text log per line made logging
        # the dominant per-transaction cost.
        self.LOG_FLUSH_INTERVAL = 0.5
        self.verbose = os.environ.get("PAXOS_VERBOSE", "0") == "1"  # keep [TRACE]/[DEBUG] lines
        self.timing = os.environ.get("PAXOS_TIMING", "0") == "1"  # log execution stage timings
        self.timers = defaultdict(float)  # stage -> accumulated seconds
        self.timer_count = 0
        self._log_lock = threading.Lock()
        self._log_fh = open(self.log_file, "a", buffering=1 << 16)
        self._request_log_fh = open(self.request_log_file, "a", buffering=1 << 16)
        self._log_last_flush = time.time()
        self._log_ts_sec = -1
        self._log_ts_str = ""

        # Initialize database connection
        if db_config is None:
            db_name = ClusterConfig.get_database_name(ClusterConfig.PORT_TO_NODE[port])
            db_config = {
                'host': 'localhost',
                'port': 5432,
                'database': db_name,
                'user': 'postgres',
                'password': 'postgres'
            }

        # Synchronous pooled store. The execution thread talks to Postgres directly;
        # psycopg2 releases the GIL while waiting, so there is no event-loop handoff
        # (which cost about 2 ms per call under load with the asyncpg variant).
        self.state_store = PostgreSQLStateStore(min_connections=2, max_connections=8, **db_config)
        self.log(f"Connected to database: {db_config['database']}")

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

        # Final PREPARE verdicts on a participant leader, so a duplicate PREPARE
        # (coordinator retry/multicast) is answered from the real decision.
        self.twopc_prepare_results = {}  # txn_id -> "success" | "aborted" | "failure"
        # Coordinator decisions: the first of {participant answer, timeout} wins.
        self.twopc_decisions = {}  # txn_id -> "C" | "A"

        # Leader-side sequencing state
        self.seq_lock = threading.Lock()  # Serializes sequence-number assignment
        self.inflight_requests = set()  # txn_keys sequenced but not yet executed here
        self.pending_accepts = {}  # seq -> last ACCEPT send time, resent until committed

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
        if not self.verbose and message.startswith(("[TRACE]", "[DEBUG]")):
            return
        now = time.time()
        if int(now) != self._log_ts_sec:
            self._log_ts_sec = int(now)
            self._log_ts_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{self._log_ts_str}] [{self.node_id}] {message}\n"
        with self._log_lock:
            self._log_fh.write(line)
            self._maybe_flush_logs()

    def _maybe_flush_logs(self, force=False):
        """Flush both log files if the flush interval elapsed. Caller holds _log_lock."""
        now = time.time()
        if force or now - self._log_last_flush >= self.LOG_FLUSH_INTERVAL:
            self._log_last_flush = now
            try:
                self._log_fh.flush()
                self._request_log_fh.flush()
            except Exception:
                pass

    def flush_logs(self):
        with self._log_lock:
            self._maybe_flush_logs(force=True)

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

    def execute_transaction(self, transaction, phase="", request=None):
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
                return self._execute_intra_shard_transaction(sender_id, receiver_id, amount)

            elif phase in ["P", "C", "A"]:
                # 2PC transaction - determine if coordinator or participant
                sender_cluster = ClusterConfig.get_cluster_for_account(sender_id)
                receiver_cluster = ClusterConfig.get_cluster_for_account(receiver_id)
                my_cluster = ClusterConfig.get_cluster_for_port(self.port)

                self.log(f"[TRACE] 2PC routing: sender_cluster={sender_cluster}, receiver_cluster={receiver_cluster}, my_cluster={my_cluster}")

                if my_cluster == sender_cluster:
                    # This is the coordinator cluster
                    self.log(f"[TRACE] Routing to COORDINATOR path (phase {phase}) for {sender_id}->{receiver_id}")
                    return self._execute_2pc_coordinator_phase(
                        phase, sender_id, receiver_id, amount, transaction, request
                    )
                elif my_cluster == receiver_cluster:
                    # This is the participant cluster
                    self.log(f"[TRACE] Routing to PARTICIPANT path (phase {phase}) for {sender_id}->{receiver_id}")
                    return self._execute_2pc_participant_phase(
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

    def execute_transaction_sync(self, transaction, phase="", request=None):
        try:
            result = self.execute_transaction(transaction, phase, request)
        except Exception as e:
            self.log(f"Error executing transaction: {e}")
            result = None
        return result if result is not None else "failure"

    def _execute_intra_shard_transaction(self, sender_id, receiver_id, amount):
        """Transfer between two accounts of this cluster as one atomic statement.

        Accounts are pre-initialized by the flush; a missing account is a routing
        error and fails the transaction instead of being silently created.
        """
        if amount < 0:
            return "failure"
        ok, reason = self.state_store.transfer(sender_id, receiver_id, amount)
        if ok:
            self.log(f"[TRACE] Intra-shard SUCCESS: {sender_id}->{receiver_id}:{amount}")
            return "success"
        self.log(f"[TRACE] Intra-shard FAILED: {sender_id}->{receiver_id}:{amount} ({reason})")
        return "failure"

    def _execute_2pc_coordinator_phase(self, phase, sender_id, receiver_id, amount, transaction, request=None):
        """Coordinator-side 2PC phases, run on every replica in sequence order.

        Locks and the WAL before-state are handled by the caller (_execute_entry):
        PREPARE debits the sender immediately (undone from the WAL on ABORT), COMMIT
        and ABORT only carry the decision to the participant from the leader.
        """
        try:
            txn_id = self.txn_id_for_request(request) if request is not None else None
            txn_proto = consensus_pb2.Transaction(
                sender_id=str(sender_id), receiver_id=str(receiver_id), amount=amount
            )

            if phase == "P":
                sender_balance = self.state_store.get_balance(sender_id)
                if sender_balance is None or sender_balance < amount:
                    self.log(
                        f"[FAILED] 2PC Coordinator PREPARE: insufficient balance for "
                        f"{sender_id}->{receiver_id}:{amount} (has {sender_balance})"
                    )
                    return "failure"
                self.state_store.update_balance(sender_id, sender_balance - amount)
                self.log(
                    f"2PC Coordinator PREPARE: debited {amount} from {sender_id} "
                    f"({sender_balance}->{sender_balance - amount})"
                )

                if self.is_leader and txn_id:
                    participant_cluster = ClusterConfig.get_participant_cluster(sender_id, receiver_id)
                    participant_port = ClusterConfig.get_leader_port(participant_cluster)
                    prepare_request = consensus_pb2.TwoPCPrepareRequest(
                        transaction_id=txn_id,
                        transaction=txn_proto,
                        coordinator_cluster_id=self.cluster_id,
                        coordinator_port=self.port,
                    )
                    self._send_prepare_async(
                        participant_cluster, participant_port, prepare_request,
                        txn_id, txn_proto,
                        original_client_id=request.client_id,
                        original_timestamp=request.timestamp,
                    )
                    self.log(f"[2PC] PREPARE sent to cluster {participant_cluster} for {txn_id}; client reply deferred")
                # The client reply is sent when the COMMIT/ABORT entry executes
                return "2pc_pending"

            elif phase == "C":
                self.log(f"2PC Coordinator COMMIT: {sender_id}->{receiver_id}:{amount} committed (txn {txn_id})")
                if self.is_leader and txn_id:
                    participant_cluster = ClusterConfig.get_participant_cluster(sender_id, receiver_id)
                    self._fire_commit_to_participant(
                        txn_id=txn_id,
                        participant_port=ClusterConfig.get_leader_port(participant_cluster),
                        commit_request=consensus_pb2.TwoPCCommitRequest(
                            transaction_id=txn_id, transaction=txn_proto
                        ),
                    )
                return "success"

            elif phase == "A":
                self.log(f"2PC Coordinator ABORT: {sender_id}->{receiver_id}:{amount} aborted (txn {txn_id})")
                if self.is_leader and txn_id:
                    participant_cluster = ClusterConfig.get_participant_cluster(sender_id, receiver_id)
                    self._fire_abort_to_participant(
                        txn_id=txn_id,
                        participant_port=ClusterConfig.get_leader_port(participant_cluster),
                        abort_request=consensus_pb2.TwoPCAbortRequest(
                            transaction_id=txn_id, transaction=txn_proto
                        ),
                    )
                return "aborted"

            self.log(f"Unknown coordinator phase: {phase}")
            return "failure"

        except Exception as e:
            self.log(f"Error in coordinator phase {phase}: {e}")
            return "failure"

    def _execute_2pc_participant_phase(self, phase, sender_id, receiver_id, amount, transaction, request=None):
        """Participant-side 2PC phases, run on every replica in sequence order.

        PREPARE credits the receiver (its before-state is in the WAL); COMMIT keeps it
        and ABORT is undone from the WAL by the caller. Locks are handled by the caller.
        """
        try:
            client_id = request.client_id if request is not None else ""
            txn_id = self.txn_id_for_request(request) if request is not None else None

            if phase == "P":
                if not txn_id or not client_id.startswith("2PC_PREPARE_"):
                    # A cross-shard transaction can only reach the participant through
                    # the coordinator's PREPARE; anything else was misrouted.
                    self.log(f"[ERROR] Participant PREPARE without 2PC context (client_id={client_id}); refusing")
                    return "failure"
                receiver_balance = self.state_store.get_balance(receiver_id)
                if receiver_balance is None:
                    self.log(f"[ABORT] 2PC Participant PREPARE: receiver {receiver_id} not found in this shard")
                    return "aborted"
                self.state_store.update_balance(receiver_id, receiver_balance + amount)
                self.log(
                    f"2PC Participant PREPARE: credited {amount} to {receiver_id} "
                    f"({receiver_balance}->{receiver_balance + amount}), txn {txn_id}"
                )
                return "success"

            elif phase == "C":
                self.log(f"2PC Participant COMMIT: {sender_id}->{receiver_id}:{amount} committed (txn {txn_id})")
                return "success"

            elif phase == "A":
                self.log(f"2PC Participant ABORT: {sender_id}->{receiver_id}:{amount} aborted (txn {txn_id}); WAL undo by caller")
                return "aborted"

            self.log(f"Unknown participant phase: {phase}")
            return "failure"

        except Exception as e:
            self.log(f"Error in participant phase {phase}: {e}")
            return "failure"

    def _reset_leader_timer(self):
        self.last_leader_msg = time.time()

    def note_committed(self, seq):
        if seq > self.max_committed_seq:
            self.max_committed_seq = seq

    def settle_election_timeout(self):
        """Switch from the startup timeouts to the normal 400-700 ms range."""
        if not self.election_timeout_settled:
            self.election_timeout_settled = True
            self.leader_timeout = random.uniform(400, 700)

    @staticmethod
    def txn_id_for_request(request):
        """Deterministic transaction id shared by every replica and both clusters.

        Client requests use "<client_id>_<timestamp>"; the 2PC phase entries carry
        the same id inside their client_id ("2PC_PREPARE_<id>", "2PC_COMMIT_<id>",
        "2PC_ABORT_<id>").
        """
        client_id = getattr(request, "client_id", "") or ""
        for prefix in ("2PC_PREPARE_", "2PC_COMMIT_", "2PC_ABORT_"):
            if client_id.startswith(prefix):
                return client_id[len(prefix):]
        return f"{client_id}_{getattr(request, 'timestamp', 0)}"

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
            response = stub.TwoPCPrepare(prepare_request, timeout=6.0)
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
            response = stub.TwoPCCommit(commit_request, timeout=2.0)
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

    MAX_2PC_DECISION_RETRIES = 5

    def _decide_2pc(self, txn_id, decision):
        """Record the coordinator's first decision for a transaction; later callers get False.

        The participant's answer and the PREPARE timeout race; whichever comes first
        decides, and the loser is ignored so exactly one COMMIT or ABORT is sequenced.
        """
        with self.twopc_lock:
            if txn_id in self.twopc_decisions:
                return False
            self.twopc_decisions[txn_id] = decision
            return True

    def _prepare_timeout_handler(self, txn_id, txn_proto, ts=None):
        if not self._decide_2pc(txn_id, "A"):
            return  # the participant's answer arrived first
        with self.twopc_lock:
            self.twopc_state.pop(txn_id, None)
        self.log(f"[TIMEOUT] PREPARE timeout for transaction {txn_id} - initiating ABORT")
        abort_request = consensus_pb2.RequestMessage(
            client_id=f"2PC_ABORT_{txn_id}",
            transaction=txn_proto,
            timestamp=ts or int(time.time() * 1000),
        )
        self.paxos_node._inject_2pc_request_directly(abort_request)

    def _send_prepare_async(self, participant_cluster, participant_port, prepare_request,
                           txn_id, txn_proto, timeout_seconds=12.0,
                           original_client_id=None, original_timestamp=None):
        """Send PREPARE to the participant off the consensus thread and turn its answer
        (or the timeout) into exactly one COMMIT or ABORT entry."""
        ts = original_timestamp if original_timestamp else int(time.time() * 1000)

        def decide(decision, reason):
            if not self._decide_2pc(txn_id, decision):
                self.log(f"[2PC] Ignoring late {decision} for {txn_id} ({reason}); already decided")
                return
            with self.twopc_lock:
                state = self.twopc_state.pop(txn_id, None)
            if state and state.get('timer'):
                state['timer'].cancel()
            prefix = "2PC_COMMIT_" if decision == "C" else "2PC_ABORT_"
            entry = consensus_pb2.RequestMessage(
                client_id=f"{prefix}{txn_id}", transaction=txn_proto, timestamp=ts
            )
            self.log(f"[2PC] Decision {decision} for {txn_id}: {reason}")
            self.paxos_node._inject_2pc_request_directly(entry)

        def call_prepare(port, timeout):
            channel = grpc.insecure_channel(f"localhost:{port}")
            try:
                stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                return stub.TwoPCPrepare(prepare_request, timeout=timeout)
            finally:
                channel.close()

        def send_rpc():
            try:
                try:
                    self.log(f"[ASYNC PREPARE] Sending to participant leader {participant_port}")
                    response = call_prepare(participant_port, 6.0)
                except Exception as err:
                    self.log(f"[ASYNC PREPARE] {participant_port} unreachable ({err}); multicasting to cluster {participant_cluster}")
                    response = self._multicast_2pc_prepare(participant_cluster, prepare_request)

                # Temporary conditions (election in progress, relay failed): retry a few times
                retries = 0
                while (response is not None and not response.prepared
                       and response.message.startswith("TEMPORARY:") and retries < 5):
                    retries += 1
                    self.log(f"[ASYNC PREPARE] Temporary failure ({response.message}); retry {retries}/5")
                    time.sleep(0.3)
                    try:
                        response = call_prepare(participant_port, 6.0)
                    except Exception:
                        response = self._multicast_2pc_prepare(participant_cluster, prepare_request)

                if response is not None and response.prepared:
                    decide("C", "participant PREPARED")
                else:
                    decide("A", response.message if response is not None else "no response from participant")
            except Exception as e:
                self.log(f"[ASYNC PREPARE] Error in send_rpc for {txn_id}: {e}")
                decide("A", f"error {e}")

        timer = threading.Timer(timeout_seconds, self._prepare_timeout_handler, args=[txn_id, txn_proto, ts])
        with self.twopc_lock:
            self.twopc_state[txn_id] = {
                'phase': 'PREPARE_SENT',
                'timer': timer,
                'request': prepare_request,
                'timestamp': time.time(),
            }
        timer.start()
        return self.twopc_executor.submit(send_rpc)

    def _multicast_2pc_abort(self, participant_cluster, abort_request):
        participant_ports = ClusterConfig.get_cluster_ports(participant_cluster)
        self.log(f"Multicasting ABORT to ports: {participant_ports}")
        for port in participant_ports:
            try:
                channel = grpc.insecure_channel(f"localhost:{port}")
                stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                response = stub.TwoPCAbort(abort_request, timeout=2.0)
                channel.close()
                if response.aborted:
                    return response
            except Exception as e:
                self.log(f"Multicast: Failed to reach {port} for ABORT: {e}")
        return None

    def _fire_commit_to_participant(self, txn_id: str, participant_port: int,
                                     commit_request, timeout_seconds: float = 3.0, attempt: int = 1):
        """Deliver the COMMIT decision to the participant; re-sent on timeout, never aborted.

        Once COMMIT has been chosen the decision is final, so the coordinator keeps
        re-sending until the participant acknowledges, multicasting to the whole
        participant cluster after the first attempt in case its leader changed.
        """
        participant_cluster = ClusterConfig.get_cluster_for_port(participant_port)

        def send_rpc():
            try:
                if attempt == 1:
                    self.log(f"[2PC COMMIT] Sending to {participant_port} for {txn_id}")
                    channel = grpc.insecure_channel(f"localhost:{participant_port}")
                    stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                    response = stub.TwoPCCommit(commit_request, timeout=2.0)
                    channel.close()
                else:
                    self.log(f"[2PC COMMIT] Re-sending (attempt {attempt}) via multicast for {txn_id}")
                    response = self._multicast_2pc_commit(participant_cluster, commit_request)

                if response is not None and response.committed:
                    self.log(f"[2PC COMMIT] ACKed for {txn_id}")
                    self._complete_2pc(txn_id, success=True, phase='COMMIT')
                    return True
                self.log(f"[2PC COMMIT] No ACK for {txn_id} yet; timer will re-send")
                return False
            except Exception as e:
                self.log(f"[2PC COMMIT] Error for {txn_id}: {e}; timer will re-send")
                return False

        timer = threading.Timer(timeout_seconds, self._on_commit_timeout, args=[txn_id])
        with self.twopc_lock:
            self.twopc_state[txn_id] = {
                'phase': 'COMMIT_SENT',
                'timer': timer,
                'request': commit_request,
                'participant_port': participant_port,
                'attempt': attempt,
                'timestamp': time.time(),
            }
        timer.start()
        self.twopc_executor.submit(send_rpc)

    def _on_commit_timeout(self, txn_id: str):
        """COMMIT not acknowledged: re-send it (bounded), never fall back to ABORT."""
        with self.twopc_lock:
            state = self.twopc_state.pop(txn_id, None)
        if state is None:
            return  # ACK arrived before the timer fired
        attempt = state.get('attempt', 1)
        if attempt >= self.MAX_2PC_DECISION_RETRIES:
            self.log(f"[COMMIT TIMEOUT] No ACK for {txn_id} after {attempt} attempts; decision stands, giving up re-sending")
            return
        self.log(f"[COMMIT TIMEOUT] No ACK for {txn_id}; re-sending COMMIT (attempt {attempt + 1})")
        self._fire_commit_to_participant(
            txn_id, state['participant_port'], state['request'], attempt=attempt + 1
        )

    def _fire_abort_to_participant(self, txn_id: str, participant_port: int,
                                   abort_request, timeout_seconds: float = 3.0, attempt: int = 1):
        """Deliver the ABORT decision to the participant; re-sent on timeout (bounded)."""
        participant_cluster = ClusterConfig.get_cluster_for_port(participant_port)

        def send_rpc():
            try:
                if attempt == 1:
                    self.log(f"[2PC ABORT] Sending to {participant_port} for {txn_id}")
                    channel = grpc.insecure_channel(f"localhost:{participant_port}")
                    stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                    response = stub.TwoPCAbort(abort_request, timeout=2.0)
                    channel.close()
                else:
                    self.log(f"[2PC ABORT] Re-sending (attempt {attempt}) via multicast for {txn_id}")
                    response = self._multicast_2pc_abort(participant_cluster, abort_request)

                if response is not None and response.aborted:
                    self.log(f"[2PC ABORT] ACKed for {txn_id}")
                    self._complete_2pc(txn_id, success=True, phase='ABORT')
                    return True
                self.log(f"[2PC ABORT] No ACK for {txn_id} yet; timer will re-send")
                return False
            except Exception as e:
                self.log(f"[2PC ABORT] Error for {txn_id}: {e}; timer will re-send")
                return False

        timer = threading.Timer(timeout_seconds, self._on_abort_timeout, args=[txn_id])
        with self.twopc_lock:
            self.twopc_state[txn_id] = {
                'phase': 'ABORT_SENT',
                'timer': timer,
                'request': abort_request,
                'participant_port': participant_port,
                'attempt': attempt,
                'timestamp': time.time(),
            }
        timer.start()
        self.twopc_executor.submit(send_rpc)

    def _on_abort_timeout(self, txn_id: str):
        """ABORT not acknowledged: re-send it (bounded)."""
        with self.twopc_lock:
            state = self.twopc_state.pop(txn_id, None)
        if state is None:
            return
        attempt = state.get('attempt', 1)
        if attempt >= self.MAX_2PC_DECISION_RETRIES:
            self.log(f"[ABORT TIMEOUT] No ACK for {txn_id} after {attempt} attempts; giving up (participant locks expire)")
            return
        self.log(f"[ABORT TIMEOUT] No ACK for {txn_id}; re-sending ABORT (attempt {attempt + 1})")
        self._fire_abort_to_participant(
            txn_id, state['participant_port'], state['request'], attempt=attempt + 1
        )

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

        try:
            line = json.dumps(entry, default=str) + "\n"
        except Exception as exc:
            self.log(f"Error encoding request event: {exc}")
            return
        with self._log_lock:
            self._request_log_fh.write(line)
            # NEW-VIEW events are what PrintView reads; make them visible right away
            self._maybe_flush_logs(force=event_type in ("NEW_VIEW_SENT", "NEW_VIEW_RECEIVED"))


class PaxosServiceImplementation(consensus_pb2_grpc.PaxosServiceServicer):
    """Enhanced Paxos service with 2PC support"""

    def __init__(self, node_data, paxos_node):
        self.data = node_data
        self.node = paxos_node

    # ===== Two-Phase Commit (2PC) Handlers =====

    def TwoPCPrepare(self, request, context):
        try:
            # Disabled/failed nodes do not answer: the coordinator times out and multicasts
            if not self.data.is_enabled or self.node.is_failed() or not self.data.is_active:
                context.abort(grpc.StatusCode.UNAVAILABLE, "Node unavailable")
                return

            txn_id = request.transaction_id
            transaction = request.transaction
            self.data.log(
                f"2PC PREPARE RPC received: txn_id={txn_id}, "
                f"{transaction.sender_id}->{transaction.receiver_id}:{transaction.amount}"
            )

            # Backups only relay; they keep no record, so a later retry is judged by the leader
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
                            transaction_id=txn_id, prepared=False,
                            message="TEMPORARY:Leader relay failed"
                        )
                self.data.log("Backup received 2PC PREPARE but no known leader")
                return consensus_pb2.TwoPCPrepareResponse(
                    transaction_id=txn_id, prepared=False,
                    message="TEMPORARY:No leader available"
                )

            # Leader: one Paxos instance per txn_id. A duplicate PREPARE (coordinator retry
            # or multicast) is answered from the recorded decision, or waits on the in-flight one.
            prepare_client_id = f"2PC_PREPARE_{txn_id}"
            with self.data.pending_2pc_prepare_lock:
                decided = self.data.twopc_prepare_results.get(txn_id)
                if decided is not None:
                    self.data.log(f"Duplicate 2PC PREPARE txn_id={txn_id}: answering from decision '{decided}'")
                    return consensus_pb2.TwoPCPrepareResponse(
                        transaction_id=txn_id, prepared=(decided == "success"),
                        message=f"Already decided ({decided})"
                    )
                entry = self.data.pending_2pc_prepare_verdicts.get(prepare_client_id)
                first_request = entry is None
                if first_request:
                    entry = {'event': threading.Event(), 'verdict': None}
                    self.data.pending_2pc_prepare_verdicts[prepare_client_id] = entry

            if first_request:
                # Fast reject when the receiver is locked by another transaction
                try:
                    prepared, prep_msg = self.data.participant.handle_prepare(
                        txn_id=txn_id,
                        sender_id=int(transaction.sender_id),
                        receiver_id=int(transaction.receiver_id),
                        amount=transaction.amount,
                    )
                except Exception as prep_err:
                    prepared, prep_msg = False, str(prep_err)
                if not prepared:
                    self.data.log(f"[ABORT] Participant rejecting PREPARE txn_id={txn_id}: {prep_msg}")
                    self._signal_prepare_verdict(prepare_client_id, "aborted")
                    return consensus_pb2.TwoPCPrepareResponse(
                        transaction_id=txn_id, prepared=False, message=prep_msg
                    )

                paxos_request = consensus_pb2.RequestMessage(
                    client_id=prepare_client_id,
                    transaction=transaction,
                    timestamp=int(time.time() * 1000),
                )
                self.data.client_request_queue.put(paxos_request)
                self.data.log(f"Leader queued 2PC PREPARE into Paxos for txn_id={txn_id}, waiting for verdict...")
            else:
                self.data.log(f"Duplicate 2PC PREPARE txn_id={txn_id} while in flight; waiting on the same verdict")

            entry['event'].wait(timeout=5.0)
            verdict = entry.get('verdict')
            if verdict is None:
                self.data.log(f"[TIMEOUT] 2PC PREPARE verdict timeout for txn_id={txn_id}")
                return consensus_pb2.TwoPCPrepareResponse(
                    transaction_id=txn_id, prepared=False,
                    message="TIMEOUT: Paxos verdict not received"
                )

            is_prepared = verdict == "success"
            self.data.log(f"2PC PREPARE verdict for txn_id={txn_id}: {verdict}")
            return consensus_pb2.TwoPCPrepareResponse(
                transaction_id=txn_id, prepared=is_prepared,
                message="PREPARED" if is_prepared else f"ABORTED ({verdict})"
            )

        except Exception as e:
            self.data.log(f"Error handling 2PC PREPARE: {e}")
            return consensus_pb2.TwoPCPrepareResponse(
                transaction_id=request.transaction_id, prepared=False, message=f"Error: {str(e)}"
            )

    def _signal_prepare_verdict(self, prepare_client_id, verdict):
        """Record the participant leader's PREPARE decision and wake every waiting RPC."""
        txn_id = prepare_client_id[len("2PC_PREPARE_"):]
        with self.data.pending_2pc_prepare_lock:
            self.data.twopc_prepare_results[txn_id] = verdict
            entry = self.data.pending_2pc_prepare_verdicts.pop(prepare_client_id, None)
        if entry is not None:
            entry['verdict'] = verdict
            entry['event'].set()
            self.data.log(f"2PC PREPARE verdict signaled: {prepare_client_id} -> {verdict}")
        else:
            self.data.log(f"2PC PREPARE verdict recorded (no waiter): {prepare_client_id} -> {verdict}")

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

    def QueryBalance(self, request, context):
        """Read-only balance query answered by the leader without running consensus.

        Linearizable reads must come from the leader (backups relay to it); weaker
        levels are served locally. The read waits briefly for an in-flight lock on the
        account so it does not return a prepared-but-undecided 2PC value.
        """
        account_str = request.account_id
        level = request.consistency_level
        try:
            if not self.data.is_enabled or self.node.is_failed() or not self.data.is_active:
                return consensus_pb2.BalanceQueryResponse(
                    account_id=account_str, success=False, message="Node unavailable",
                    consistency_level=level, leader_port=self.data.known_leader_port or 0,
                )
            account_id = int(account_str)
            if ClusterConfig.get_cluster_for_account(account_id) != self.data.cluster_id:
                return consensus_pb2.BalanceQueryResponse(
                    account_id=account_str, success=False, message="Wrong cluster",
                    consistency_level=level,
                )
            if level == consensus_pb2.LINEARIZABLE and not self.data.is_leader:
                leader_port = self.data.get_current_leader_port()
                if leader_port and leader_port != self.data.port:
                    try:
                        channel = grpc.insecure_channel(f"localhost:{leader_port}")
                        stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                        response = stub.QueryBalance(request, timeout=3.0)
                        channel.close()
                        return response
                    except Exception as relay_error:
                        self.data.log(f"Balance relay to leader {leader_port} failed: {relay_error}")
                return consensus_pb2.BalanceQueryResponse(
                    account_id=account_str, success=False, message="TEMPORARY:No leader available",
                    consistency_level=level, leader_port=leader_port or 0,
                )

            deadline = time.time() + 2.0
            while self.data.lock_manager.is_locked(account_id) and time.time() < deadline:
                time.sleep(0.02)
            still_locked = self.data.lock_manager.is_locked(account_id)
            balance = self.data.state_store.get_balance(account_id)
            if balance is None:
                return consensus_pb2.BalanceQueryResponse(
                    account_id=account_str, success=False, message="Account not found",
                    consistency_level=level, leader_port=self.data.port,
                )
            self.data.log(f"Balance query {account_id} -> {balance}{' (locked)' if still_locked else ''}")
            return consensus_pb2.BalanceQueryResponse(
                account_id=account_str, balance=balance, success=True,
                message="LOCKED" if still_locked else "OK",
                consistency_level=level, leader_port=self.data.port,
            )
        except Exception as e:
            self.data.log(f"Error handling balance query: {e}")
            return consensus_pb2.BalanceQueryResponse(
                account_id=account_str, success=False, message=f"Error: {e}", consistency_level=level,
            )

    # ===== Batched consensus messages =====

    def AcceptBatch(self, request, context):
        """Backup side: store every proposal in the batch, answer with one ACCEPTED batch."""
        try:
            if not self.data.is_enabled or self.node.is_failed() or not self.data.is_active:
                return consensus_pb2.Empty()
            ballot = request.ballot_number
            if not (
                self.data.promised_ballot is None
                or self.node._is_higher_ballot(ballot, self.data.promised_ballot)
                or self.node._is_same_ballot(ballot, self.data.promised_ballot)
            ):
                self.data.log(f"Ignoring ACCEPT batch with stale ballot {ballot.term_id}")
                return consensus_pb2.Empty()

            seqs = []
            for acc in request.accepts:
                req = acc.message
                seq_num = acc.sequence_number
                self.node._update_current_set_number(req)
                self.data.accepted_proposals[seq_num] = (ballot, req, acc.phase)
                if self.data.timing or self.data.verbose:
                    self.node.record_request_event(
                        "ACCEPTED_PROPOSAL", req, sequence_number=seq_num,
                        extra={"ballot_term": ballot.term_id},
                    )
                seqs.append(seq_num)
            self.data._reset_leader_timer()
            if not seqs:
                return consensus_pb2.Empty()
            self.data.log(f"Received ACCEPT batch of {len(seqs)} (seq {seqs[0]}..{seqs[-1]})")

            leader_port = ballot.node_id
            stub = self.node.peer_stubs.get(leader_port)
            if stub is None:
                stub = self.node._get_peer_stub(leader_port)
            if stub is None:
                self.data.log(f"No stub for leader {leader_port}; cannot answer ACCEPT batch")
                return consensus_pb2.Empty()
            accepted = consensus_pb2.AcceptedBatchMessage(
                ballot_number=ballot, backup_node_id=self.data.port, sequence_numbers=seqs
            )
            self.node._rpc_async(stub.AcceptedBatch, accepted, leader_port, "ACCEPTED_BATCH")
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling accept batch: {e}")
            return consensus_pb2.Empty()

    def AcceptedBatch(self, request, context):
        """Leader side: count votes for every sequence in the batch, commit those with a
        majority, and send them to the backups as one COMMIT batch."""
        try:
            if not self.data.is_enabled or self.node.is_failed() or not self.data.is_active:
                return consensus_pb2.Empty()
            ballot = request.ballot_number
            sender = request.backup_node_id
            majority_needed = self.data.get_majority_size()
            newly_committed = []
            for seq in request.sequence_numbers:
                if seq in self.data.committed_log:
                    continue
                proposal = self.data.accepted_proposals.get(seq)
                if proposal is None:
                    continue  # unknown here (e.g. proposed by a previous leader)
                message = proposal[1]
                current = self.data.accepts_received.get(seq)
                if current is None:
                    current = {"ballot": ballot, "nodes": set(), "message": message}
                    self.data.accepts_received[seq] = current
                if self.node._is_same_ballot(ballot, current["ballot"]):
                    current["nodes"].add(sender)
                    if len(current["nodes"]) + 1 >= majority_needed:
                        newly_committed.append((seq, current["message"], ballot))
                        self.data.accepts_received.pop(seq, None)
                elif self.node._is_higher_ballot(ballot, current["ballot"]):
                    self.data.accepts_received[seq] = {"ballot": ballot, "nodes": {sender}, "message": message}
            if newly_committed:
                self._commit_sequences(newly_committed)
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling accepted batch: {e}")
            return consensus_pb2.Empty()

    def CommitBatch(self, request, context):
        """Backup side: record every COMMIT in the batch, then schedule execution once."""
        try:
            if not self.data.is_enabled or self.node.is_failed() or not self.data.is_active:
                return consensus_pb2.Empty()
            for commit in request.commits:
                self.node._update_current_set_number(commit.message)
                self._record_commit(commit)
            self.data._reset_leader_timer()
            if len(request.commits):
                self.data.log(
                    f"Received COMMIT batch of {len(request.commits)} "
                    f"(seq {request.commits[0].sequence_number}..{request.commits[-1].sequence_number})"
                )
            self.node._signal_execution()
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling commit batch: {e}")
            return consensus_pb2.Empty()

    def _commit_sequences(self, items):
        """Commit several (seq, message, ballot) at once and send one COMMIT batch."""
        commits = []
        for seq, message, ballot in items:
            commit_msg = self._commit_sequence(seq, message, ballot, broadcast=False)
            if commit_msg is not None:
                commits.append(commit_msg)
        if not commits:
            return
        batch = consensus_pb2.CommitBatchMessage(ballot_number=items[0][2], commits=commits)
        for port, stub in self.node.peer_stubs.items():
            self.node._rpc_async(stub.CommitBatch, batch, port, "COMMIT_BATCH")
        self.data.log(
            f"Committed batch of {len(commits)} (seq {commits[0].sequence_number}..{commits[-1].sequence_number}); execution scheduled"
        )
        self.node._signal_execution()

    # ===== Original Paxos Handlers (from paxos_node_server.py) =====

    def _accept_client_request(self, request):
        """Validate/route one client request. Returns the request if it must go through
        consensus (the caller enqueues it), None if it was handled or dropped here."""
        self.node._update_current_set_number(request)

        if self.node.is_failed():
            self.data.log("Node in fail-stop mode; ignoring client request")
            return None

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
            return None

        if not self.data.is_enabled:
            self.node.record_request_event("REQUEST_IGNORED_DISABLED", request)
            self.data.log("Node disabled; ignoring client request")
            return None

        consistency_level = getattr(request, 'consistency_level', consensus_pb2.LINEARIZABLE)

        if consistency_level == consensus_pb2.CAUSAL:
            # Always queue - worker handles leader check and routing
            self._enqueue_causal_request_from_handler(request)
            self.data._reset_leader_timer()
            self.node.record_request_event("CAUSAL_REQUEST_QUEUED", request)
            self.data.log(f"[CAUSAL] Queued causal request: {request.client_id}")
            return None

        if consistency_level == consensus_pb2.EVENTUAL:
            self.data.eventual_pending_queue.put(request)
            self.data.log(f"[EVENTUAL] Queued eventual request: {request.client_id}")
            return None

        # LINEARIZABLE: full Paxos consensus (cross-shard requests get phase "P")
        self.data._reset_leader_timer()
        if self.data.timing or self.data.verbose:
            self.node.record_request_event("REQUEST_QUEUED", request)
        self.data.log(f"[TRACE] Queued client request: {request.client_id}")
        return request

    def Request(self, request, context):
        try:
            queued = self._accept_client_request(request)
            if queued is not None:
                self.data.client_request_queue.put(queued)
            return consensus_pb2.Empty()
        except Exception as e:
            import traceback
            self.data.log(f"Error handling request: {e}\n{traceback.format_exc()}")
            return consensus_pb2.Empty()

    def RequestBatch(self, request, context):
        """Many client requests in one RPC; they enter the consensus queue as one item."""
        try:
            queued = []
            for r in request.requests:
                try:
                    accepted = self._accept_client_request(r)
                except Exception as e:
                    self.data.log(f"Error handling batched request {r.client_id}: {e}")
                    continue
                if accepted is not None:
                    queued.append(accepted)
            if queued:
                self.data.client_request_queue.put(queued)
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling request batch: {e}")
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

            # Promise right away when the timer has expired or when this node has never
            # seen a leader (startup): there is no live leader to protect.
            never_had_leader = self.data.promised_ballot is None and self.data.known_leader_port is None
            if self.node._leader_timer_expired() or never_had_leader:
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
        self.data.settle_election_timeout()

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

    def _record_commit(self, request):
        """Record one COMMIT (a CommitMessage) in the committed log; used by the
        single-message and batched handlers. Execution is signaled by the caller."""
        seq_num = request.sequence_number
        req = request.message
        phase = getattr(request, 'phase', '')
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
            return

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
        self.data.note_committed(seq_num)
        self.data._reset_leader_timer()
        self.data.log(f"[TRACE] Stored committed seq={seq_num} phase='{phase}'")

        if txn_key:
            entry = self.data.processed_transactions.setdefault(txn_key, {})
            entry.setdefault("verdict", None)
            entry["ballot"] = {
                "term_id": request.ballot_number.term_id,
                "node_id": request.ballot_number.node_id,
            }
            entry["sequence_number"] = seq_num
            self.data.processed_transactions[txn_key] = entry

        if self.data.timing or self.data.verbose:
            self.node.record_request_event(
                "COMMIT_RECORDED",
                req,
                sequence_number=seq_num,
                extra={
                    "ballot_term": request.ballot_number.term_id,
                    "is_noop": is_noop,
                },
            )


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

            self._record_commit(request)
            self.node._signal_execution()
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

            hb_ballot = request.ballot_number if request.HasField("ballot_number") else None
            promised = self.data.promised_ballot

            # A heartbeat from a ballot below what we promised comes from a stale leader
            if hb_ballot is not None and promised is not None and self.node._is_higher_ballot(promised, hb_ballot):
                self.data.log(
                    f"Ignoring stale heartbeat from ballot ({hb_ballot.term_id}, {hb_ballot.node_id}); "
                    f"promised ({promised.term_id}, {promised.node_id})"
                )
                return consensus_pb2.Empty()

            if self.data.is_leader:
                if hb_ballot is None or self.node._is_higher_ballot(hb_ballot, self.data.current_ballot):
                    self.data.log("Received heartbeat from a higher ballot while leader - stepping down")
                    self.node._become_backup(hb_ballot.node_id if hb_ballot is not None else None)
                else:
                    return consensus_pb2.Empty()  # lower ballot than ours: ignore

            if hb_ballot is not None:
                # Learn (or re-learn) the leader, e.g. after missing its NEW-VIEW while disabled
                self.data.known_leader_port = hb_ballot.node_id
                if promised is None or self.node._is_higher_ballot(hb_ballot, promised):
                    self.data.promised_ballot = consensus_pb2.BallotNumber(
                        term_id=hb_ballot.term_id, node_id=hb_ballot.node_id
                    )
                self.data.settle_election_timeout()

            self.data._reset_leader_timer()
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

            self.node._rpc_async(stub.Accepted, accepted_msg, leader_port, "ACCEPTED")
            self.data.log(f"Sent ACCEPTED to leader {leader_port}")
        except Exception as e:
            self.data.log(f"Error sending ACCEPTED: {e}")

    def _send_response_to_client(
        self, request, ballot, verdict, sequence_number=None, note=None, batch=None
    ):
        # Handle 2PC phase responses:
        # - 2PC_PREPARE_*: Internal participant operation, skip response
        # - 2PC_COMMIT_*: Final result, extract original client_id and send response
        # - 2PC_ABORT_*: Final result, extract original client_id and send response
        client_id = request.client_id

        if client_id.startswith("2PC_PREPARE_"):
            # Internal participant entry: hand the verdict to the waiting TwoPCPrepare RPC
            self._signal_prepare_verdict(client_id, verdict)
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
        if batch is not None:
            batch.append(response_msg)  # sent by _flush_responses in one RPC
            return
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
        client_id = request.client_id
        context = self.data.format_request_context(request)

        def _on_done(fut):
            try:
                fut.result()
                self.data.log(f"Sent response to client {client_id}{seq_info}: {verdict}{note_suffix} ({context})")
                return
            except Exception as exc:
                self.data.log(f"Failed to send response to client {client_id}{seq_info}: {exc}, retrying with fresh channel...")
            try:
                self.node.close_client_stub()
                fresh = self.node.get_client_stub()
                if fresh:
                    fresh.Response(response_msg, timeout=2.0)
                    self.data.log(f"Sent response to client {client_id}{seq_info} (retry succeeded): {verdict}{note_suffix}")
                else:
                    self.data.log(f"Failed to create fresh client stub for {client_id}{seq_info}")
            except Exception as retry_exc:
                self.data.log(f"Retry failed for {client_id}{seq_info}: {retry_exc}")

        try:
            stub.Response.future(response_msg, timeout=2.0).add_done_callback(_on_done)
        except Exception as exc:
            self.data.log(f"Failed to start response RPC for {client_id}{seq_info}: {exc}")

    def _flush_responses(self, batch):
        """Send the accumulated client replies as one RPC (falls back to single
        replies for a client that only implements Response)."""
        if not batch:
            return
        responses = list(batch)
        batch.clear()
        stub = self.node.get_client_stub()
        if stub is None:
            self.data.log(f"Unable to send {len(responses)} responses (no client stub)")
            return
        message = consensus_pb2.ResponseBatchMessage(responses=responses)

        def _send_singly(target):
            for r in responses:
                try:
                    target.Response.future(r, timeout=2.0)
                except Exception as e:
                    self.data.log(f"Single response send failed: {e}")

        def _on_done(fut):
            try:
                fut.result()
                self.data.log(f"Sent {len(responses)} responses in one batch")
                return
            except grpc.RpcError as exc:
                if exc.code() == grpc.StatusCode.UNIMPLEMENTED:
                    _send_singly(stub)
                    return
                self.data.log(f"Response batch failed: {exc.code()}; retrying with fresh channel")
            except Exception as exc:
                self.data.log(f"Response batch failed: {exc}; retrying with fresh channel")
            try:
                self.node.close_client_stub()
                fresh = self.node.get_client_stub()
                if fresh:
                    fresh.ResponseBatch(message, timeout=2.0)
                    self.data.log(f"Response batch retry succeeded ({len(responses)})")
            except Exception as retry_exc:
                self.data.log(f"Response batch retry failed: {retry_exc}")

        try:
            stub.ResponseBatch.future(message, timeout=2.0).add_done_callback(_on_done)
        except Exception as exc:
            self.data.log(f"Failed to start response batch RPC: {exc}")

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

    def _commit_sequence(self, seq, message, ballot, broadcast=True):
        if seq in self.data.committed_log:
            self.data.log(f"Seq {seq} already committed; skipping recommit")
            return None

        # Get phase from accepted_proposals if available
        phase = ''
        if seq in self.data.accepted_proposals:
            _, _, phase = self.data.accepted_proposals[seq]

        # Store as dict with request and phase for 2PC support
        self.data.committed_log[seq] = {"request": message, "phase": phase}
        self.data.note_committed(seq)
        self.data.pending_accepts.pop(seq, None)

        is_noop = self.node._is_noop_request(message)
        self.data.placeholder_sequences.discard(seq)

        txn_key = None if is_noop else (self.data.seq_txn_key.get(seq) or self.data.build_transaction_key(message))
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
            if self.data.timing or self.data.verbose:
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
        if not broadcast:
            return commit_msg
        for port, stub in self.node.peer_stubs.items():
            self.node._rpc_async(stub.Commit, commit_msg, port, "COMMIT")

        self.data.log(f"[TRACE] Committed seq={seq}; execution scheduled")
        self.node._signal_execution()
        return commit_msg


class StableLeaderPaxosNode:
    """Enhanced Stable Leader Paxos Node with database and 2PC support"""

    # A committed-log gap older than this is fetched from peers (a lost COMMIT);
    # younger gaps are just in-flight consensus messages.
    GAP_CATCHUP_AFTER = 0.5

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
        self._election_thread = None
        self._exec_signal = threading.Event()
        self._batch_verdicts = {}  # seq -> verdict computed by a batched execution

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
                self._rpc_async(stub.Checkpoint, checkpoint_msg, port, "CHECKPOINT")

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
                self.data.state_store.update_balance(int(account_id), balance)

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
            self._become_backup(None)
        self.data.log("Node disabled")

    def enable_node(self):
        was_enabled = self.data.is_enabled
        self.data.is_enabled = True
        self.data._reset_leader_timer()
        self._ensure_election_timer_thread()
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
        self._ensure_election_timer_thread()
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
                    self.data.state_store.update_balance(int(account_id), balance)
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

        response_batch = []  # client replies produced by this pass, sent in one RPC
        for retry in range(2):
            needs_catchup = False

            with self._commit_lock:
                max_committed_seq = self.data.max_committed_seq
                while True:
                    next_seq = self.data.last_executed_sequence + 1
                    entry = self.data.committed_log.get(next_seq)
                    if entry is None:
                        if next_seq <= max_committed_seq:
                            # A later sequence is committed but this one is not yet. With
                            # asynchronous ACCEPT/COMMIT delivery that is normal for a few
                            # milliseconds, so wait. Only a gap that stays open is fetched
                            # from the peers (a lost COMMIT); it is never filled with a
                            # NOOP here, that belongs to the new leader's NEW-VIEW alone.
                            now = time.time()
                            first_seen = self.data.gap_seen_at.setdefault(next_seq, now)
                            if now - first_seen >= self.GAP_CATCHUP_AFTER:
                                self.data.log(
                                    f"Gap at seq={next_seq} open for {now - first_seen:.1f}s; fetching from peers"
                                )
                                self.data.gap_seen_at[next_seq] = now  # rate-limit attempts
                                needs_catchup = True
                        break
                    self.data.gap_seen_at.pop(next_seq, None)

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
                    txn_key = None if is_noop else (
                        self.data.seq_txn_key.get(next_seq) or self.data.build_transaction_key(request)
                    )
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
                            verdict = self._batch_verdicts.pop(next_seq, None)
                            if verdict is None and phase == "":
                                # Execute the run of consecutive intra-shard entries that
                                # starts here in one database round trip.
                                self._execute_intra_shard_run(next_seq)
                                verdict = self._batch_verdicts.pop(next_seq, None)
                            if verdict is None:
                                verdict = self._execute_entry(request, phase)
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
                            self.data.inflight_requests.discard(txn_key)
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
                            request, ballot, verdict, sequence_number=next_seq, note="committed",
                            batch=response_batch,
                        )
                        if len(response_batch) >= self.RESPONSE_BATCH_MAX:
                            self.service_impl._flush_responses(response_batch)

            if needs_catchup and self.data.is_enabled and not self.data.is_failed:
                self._catch_up_from_cluster()
            else:
                break

        self.service_impl._flush_responses(response_batch)

    # ===== Entry execution with locks and WAL =====

    EXEC_BATCH_MAX = 64  # intra-shard entries applied per database round trip
    RESPONSE_BATCH_MAX = 64  # client replies per RPC

    def _execute_intra_shard_run(self, start_seq):
        """Apply the run of consecutive committed intra-shard entries starting at
        start_seq with one database call; verdicts land in self._batch_verdicts.

        Falls back silently (nothing recorded) if the run is empty or the call fails,
        in which case the caller executes the entry on its own.
        """
        data = self.data
        run, keys = [], set()
        seq = start_seq
        while len(run) < self.EXEC_BATCH_MAX:
            entry = data.committed_log.get(seq)
            if entry is None:
                break
            req = entry.get("request") if isinstance(entry, dict) else entry
            phase = entry.get("phase", "") if isinstance(entry, dict) else ""
            if req is None or phase != "" or self._is_noop_request(req):
                break
            key = data.seq_txn_key.get(seq) or data.build_transaction_key(req)
            processed = data.processed_transactions.get(key)
            if key in keys or (processed and processed.get("verdict") is not None):
                break  # duplicate of an earlier entry: leave it to the per-entry path
            try:
                item = (int(req.transaction.sender_id), int(req.transaction.receiver_id), req.transaction.amount)
            except (ValueError, AttributeError):
                break
            run.append((seq, req, item))
            keys.add(key)
            seq += 1
        if not run:
            return

        t0 = time.perf_counter()
        txn_ids = []
        for seq, req, _ in run:
            txn_id = data.txn_id_for_request(req)
            accounts = self._accounts_in_my_cluster(req)
            if accounts and not data.lock_manager.try_acquire_locks(accounts, txn_id):
                data.lock_manager.force_acquire_locks(accounts, txn_id)
            txn_ids.append(txn_id)
        try:
            results = data.state_store.transfer_batch([item for _, _, item in run])
        except Exception as e:
            data.log(f"[EXEC] Batched transfer failed ({e}); falling back to per-entry execution")
            for txn_id in txn_ids:
                data.lock_manager.release_all_transaction_locks(txn_id)
            return
        for (seq, req, item), txn_id, (ok, reason) in zip(run, txn_ids, results):
            verdict = "success" if ok else "failure"
            if ok:
                data.log(f"[TRACE] Intra-shard SUCCESS: {item[0]}->{item[1]}:{item[2]}")
            else:
                data.log(f"[TRACE] Intra-shard FAILED: {item[0]}->{item[1]}:{item[2]} ({reason})")
            self._finish_entry(txn_id, "", verdict)
            self._batch_verdicts[seq] = verdict
        data.timers["batch_execute"] += time.perf_counter() - t0
        data.timers["batch_entries"] += len(run)
        data.timer_count += len(run)
        if data.timing and data.timer_count % 100 < len(run):
            n = data.timer_count
            data.log("[TIMING] per-entry ms over %d entries: %s" % (
                n, " ".join(f"{k}={v * 1000 / n:.2f}" for k, v in sorted(data.timers.items()))))

    def _execute_entry(self, request, phase):
        """Execute one committed entry: take locks, record the WAL before-state, apply
        the transaction, then release or retain locks/WAL depending on the 2PC phase."""
        data = self.data
        timers = data.timers
        t0 = time.perf_counter()
        txn_id = data.txn_id_for_request(request)
        accounts = self._accounts_in_my_cluster(request)

        if accounts and phase in ("", "P"):
            # The leader already holds these locks from ACCEPT time. Replicas apply the
            # committed order, so a conflicting local lock can only be stale: evict it.
            if not data.lock_manager.try_acquire_locks(accounts, txn_id):
                holders = {acc: data.lock_manager.get_lock_holder(acc) for acc in accounts}
                data.log(f"[LOCK] Evicting stale holders {holders} for {txn_id} (applying committed order)")
                data.lock_manager.force_acquire_locks(accounts, txn_id)
            t1 = time.perf_counter(); timers["lock"] += t1 - t0
            # The WAL only ever undoes a 2PC PREPARE; an intra-shard transfer is a
            # single atomic statement that is never rolled back, so skip it there.
            if phase == "P" and not data.wal_manager.has_entry(txn_id):
                before_state = data.state_store.get_balances(accounts) or {}
                t2 = time.perf_counter(); timers["wal_read"] += t2 - t1
                data.wal_manager.log_before_state(txn_id, accounts, before_state)
                data.log(f"[TRACE] Logged before-state for {txn_id}: {before_state}")
                t1 = time.perf_counter(); timers["wal_persist"] += t1 - t2
            t0 = t1

        verdict = data.execute_transaction_sync(request.transaction, phase, request)
        t3 = time.perf_counter(); timers["execute"] += t3 - t0
        self._finish_entry(txn_id, phase, verdict)
        timers["finish"] += time.perf_counter() - t3
        data.timer_count += 1
        if data.timing and data.timer_count % 100 == 0:
            n = data.timer_count
            data.log("[TIMING] per-entry ms over %d entries: %s" % (
                n, " ".join(f"{k}={v * 1000 / n:.2f}" for k, v in sorted(timers.items()))))
        return verdict

    def _finish_entry(self, txn_id, phase, verdict):
        """Release or retain locks and WAL after an entry executed."""
        data = self.data
        if phase == "P" and verdict in ("success", "2pc_pending"):
            data.log(f"[TRACE] Retained locks and WAL for {txn_id} until COMMIT/ABORT")
            return
        if phase == "A":
            self._wal_restore(txn_id)
        else:
            # COMMIT, a completed intra-shard transfer, or a PREPARE that changed nothing
            data.wal_manager.commit(txn_id)
        data.lock_manager.release_all_transaction_locks(txn_id)
        data.log(f"[TRACE] Released locks for {txn_id} (phase='{phase}', verdict={verdict})")

    def _wal_restore(self, txn_id):
        """Undo a transaction from its WAL before-state (used for 2PC ABORT)."""
        data = self.data

        def apply(account_id, balance):
            data.state_store.update_balance(account_id, balance)

        if data.wal_manager.rollback(txn_id, apply=apply):
            data.log(f"[WAL] Restored before-state for {txn_id}")
        else:
            data.log(f"[WAL] No WAL entry for {txn_id}; nothing to undo")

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
            self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=64))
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

            # Committed entries are executed on one dedicated thread instead of the
            # gRPC handler threads, so consensus messages are answered immediately.
            self._execution_thread = threading.Thread(
                target=self._execution_worker, daemon=True, name="execute"
            )
            self._execution_thread.start()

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

            self._ensure_election_timer_thread()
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

            # Close database connections
            try:
                self.data.state_store.close()
            except Exception as e:
                self.data.log(f"Error closing database: {e}")

            self.server.stop(grace=5)
        self.close_client_stub()
        self.data.flush_logs()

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
        """Flush the logs every second and save node state once a minute."""
        ticks = 0
        while self.data.is_active:
            try:
                time.sleep(1)
                self.data.flush_logs()
                ticks += 1
                if ticks % 60 == 0:
                    self.data.save_state()
            except Exception as e:
                self.data.log(f"State save error: {e}")
                time.sleep(1)

    # ===== Leader heartbeat =====

    def _leader_heartbeat(self):
        # Exit loop immediately if node becomes disabled, failed, or inactive
        while self.data.is_active and self.data.is_leader and self.data.is_enabled and not self.data.is_failed:
            try:
                self.data._reset_leader_timer()
                heartbeat_msg = consensus_pb2.HeartbeatMessage(ballot_number=self.data.current_ballot)
                for port, stub in self.peer_stubs.items():
                    if port != self.data.port:
                        self._rpc_async(stub.Heartbeat, heartbeat_msg, port, "Heartbeat", timeout=1.0)
                self._resend_pending_accepts()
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

    def _resend_pending_accepts(self, max_age=1.0):
        """Re-broadcast ACCEPTs that never reached a quorum (e.g. backups were down)."""
        now = time.time()
        stale = [
            seq for seq, sent in list(self.data.pending_accepts.items())
            if now - sent >= max_age and seq not in self.data.committed_log
        ]
        for seq in sorted(stale):
            proposal = self.data.accepted_proposals.get(seq)
            if proposal is None:
                self.data.pending_accepts.pop(seq, None)
                continue
            _, request, _ = proposal
            self.data.log(f"Re-sending ACCEPT for uncommitted seq={seq}")
            self._send_accept_to_backups(seq, request)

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

    def _ensure_election_timer_thread(self):
        """(Re)start the election timer; the loop exits while the node is disabled or failed."""
        if self._election_thread is None or not self._election_thread.is_alive():
            self._election_thread = threading.Thread(target=self._election_timer, daemon=True)
            self._election_thread.start()

    def _signal_execution(self):
        self._exec_signal.set()

    def _execution_worker(self):
        """Apply committed entries in order whenever a commit is signaled."""
        while self.data.is_active:
            self._exec_signal.wait(timeout=0.2)
            self._exec_signal.clear()
            try:
                before = self.data.last_executed_sequence
                t0 = time.perf_counter()
                self._apply_commits_in_order()
                # "apply_total" includes everything around _execute_entry: events,
                # responses, checkpoints, cached-verdict handling.
                self.data.timers["apply_total"] += time.perf_counter() - t0
                self.data.timers["apply_entries"] += self.data.last_executed_sequence - before
            except Exception as e:
                self.data.log(f"[EXEC] Error applying commits: {e}")

    def _rpc_async(self, method, message, port, what, timeout=2.0):
        """Fire an RPC without waiting for it; failures are only logged."""
        try:
            future = method.future(message, timeout=timeout)
        except Exception as e:
            self.data.log(f"Error sending {what} to {port}: {e}")
            return None

        def _done(f):
            try:
                f.result()
            except Exception as e:
                self.data.log(f"{what} to {port} failed: {e}")

        future.add_done_callback(_done)
        return future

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

    BATCH_MAX = 64  # requests sequenced together into one ACCEPT batch
    BATCH_LINGER = 0.002  # seconds to wait for more requests when a batch is small
    BATCH_LINGER_BELOW = 16  # linger only when fewer requests than this are queued

    def _process_queued_requests(self):
        import queue
        self.data.log("Request processing thread started")
        while self.data.is_active:
            try:
                first = self.data.client_request_queue.get(timeout=1)
            except queue.Empty:
                continue
            # Take whatever else is already queued so one ACCEPT batch carries it all;
            # under light load the batch is a single request and adds no delay.
            items = [first]

            def drain():
                while len(items) < self.BATCH_MAX:
                    try:
                        items.append(self.data.client_request_queue.get_nowait())
                    except queue.Empty:
                        break

            def flatten():
                out = []
                for item in items:  # a RequestBatch arrives as one list item
                    if isinstance(item, list):
                        out.extend(item)
                    else:
                        out.append(item)
                return out

            drain()
            requests = flatten()
            if self.data.is_leader and len(requests) < self.BATCH_LINGER_BELOW:
                # A short linger lets a few more requests join this batch, so the
                # per-batch consensus RPCs amortize over more transactions.
                time.sleep(self.BATCH_LINGER)
                drain()
                requests = flatten()

            batch = []
            for request in requests:
                try:
                    if not self.data.is_enabled:
                        self.data.log("Node disabled; dropping queued client request")
                        self.record_request_event("DROPPED_DISABLED", request)
                        continue
                    if self.data.is_failed:
                        self.data.client_request_queue.put(request)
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
                        continue

                    if self.data.is_leader:
                        self._handle_request_as_leader(request, batch=batch, txn_key=txn_key)
                    else:
                        self._forward_request_to_leader(request)
                except Exception as e:
                    import traceback
                    self.data.log(f"[ERROR] Exception in request processing loop: {e}")
                    self.data.log(f"[ERROR] Traceback: {traceback.format_exc()}")
            for _ in items:
                self.data.client_request_queue.task_done()

            if batch:
                try:
                    self._send_accept_batch(batch)
                except Exception as e:
                    self.data.log(f"[ERROR] Sending ACCEPT batch failed: {e}")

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
        """Feed a COMMIT/ABORT decision into consensus. It joins the request queue, so
        it is sequenced in the next ACCEPT batch (or forwarded if we are no longer
        leader) instead of costing a thread and its own single-message RPCs."""
        self.data.log(f"[TRACE] Queuing 2PC decision entry {request.client_id}")
        self.data.client_request_queue.put(request)
        return self.data.is_leader and self.data.is_enabled and not self.data.is_failed

    # ===== Leader admission: ownership, locks, sequencing =====

    def _accounts_in_my_cluster(self, request):
        """Accounts of this request that this cluster is responsible for."""
        try:
            sender_id = int(request.transaction.sender_id)
            receiver_id = int(request.transaction.receiver_id)
        except (ValueError, AttributeError):
            return []
        accounts = []
        if ClusterConfig.get_cluster_for_account(sender_id) == self.data.cluster_id:
            accounts.append(sender_id)
        if ClusterConfig.get_cluster_for_account(receiver_id) == self.data.cluster_id and receiver_id != sender_id:
            accounts.append(receiver_id)
        return accounts

    def _request_belongs_to_cluster(self, request):
        """Client transactions go to the sender's (coordinator) cluster and 2PC entries
        to the cluster owning the account they act on; anything else was misrouted."""
        try:
            sender_id = int(request.transaction.sender_id)
            receiver_id = int(request.transaction.receiver_id)
        except (ValueError, AttributeError):
            return True  # NOOP and other internal entries
        sender_cluster = ClusterConfig.get_cluster_for_account(sender_id)
        receiver_cluster = ClusterConfig.get_cluster_for_account(receiver_id)
        mine = self.data.cluster_id
        client_id = request.client_id
        if client_id.startswith("2PC_PREPARE_"):
            return receiver_cluster == mine
        if client_id.startswith("2PC_COMMIT_") or client_id.startswith("2PC_ABORT_"):
            return mine in (sender_cluster, receiver_cluster)
        return sender_cluster == mine

    def _try_lock_for_request(self, request):
        accounts = self._accounts_in_my_cluster(request)
        if not accounts:
            return True
        return self.data.lock_manager.try_acquire_locks(accounts, self.data.txn_id_for_request(request))

    def _handle_request_as_leader(self, request, batch=None, txn_key=None):
        if not self.data.is_enabled:
            self.data.log("Node disabled; cannot handle leader request")
            return
        if self.data.is_failed:
            self.data.log("Node in fail-stop mode; cannot handle leader request")
            return

        if txn_key is None:
            txn_key = self.data.build_transaction_key(request)
        with self.data.seq_lock:
            if txn_key and txn_key in self.data.processed_transactions:
                cached = self.data.processed_transactions[txn_key]
                self.data.record_request_event(
                    "LEADER_DUPLICATE_DROPPED", request, extra={"verdict": cached.get("verdict")}
                )
                self.service_impl._respond_with_cached_result(request, cached)
                return
            if txn_key and txn_key in self.data.inflight_requests:
                self.data.log(f"Duplicate of in-flight request {txn_key}; already sequenced")
                return

            if not self._request_belongs_to_cluster(request):
                self.data.record_request_event("DROPPED_WRONG_CLUSTER", request)
                self.data.log(
                    f"Dropping request for accounts this cluster does not own "
                    f"({self.data.format_request_context(request)})"
                )
                return

            phase = self._determine_transaction_phase(request)

            # The leader takes the locks before sending ACCEPT and simply skips a
            # transaction whose accounts are locked; the client retries it later.
            if phase in ("", "P") and not self._is_noop_request(request):
                if not self._try_lock_for_request(request):
                    holders = {
                        acc: self.data.lock_manager.get_lock_holder(acc)
                        for acc in self._accounts_in_my_cluster(request)
                    }
                    if request.client_id.startswith("2PC_PREPARE_"):
                        # Participant side: the coordinator is waiting, answer ABORT
                        self.data.log(f"[ABORT] Participant PREPARE {request.client_id}: receiver locked by {holders}")
                        self.service_impl._signal_prepare_verdict(request.client_id, "aborted")
                    else:
                        self.data.record_request_event("SKIPPED_LOCKED", request, extra={"holders": holders})
                        self.data.log(f"[SKIP] {self.data.format_request_context(request)}: accounts locked by {holders}")
                        # Tell the client right away so it re-sends after a short backoff
                        # instead of waiting for its full request timeout.
                        self.service_impl._send_response_to_client(
                            request, self.data.current_ballot, "retry", note="skipped"
                        )
                    return

            self.data._reset_leader_timer()
            if txn_key:
                self.data.pending_no_leader_requests.discard(txn_key)
                self.data.inflight_requests.add(txn_key)

            seq_num = self.data.next_sequence_number
            self.data.next_sequence_number += 1
            self.data.accepted_proposals[seq_num] = (self.data.current_ballot, request, phase)
            if txn_key:
                self.data.seq_txn_key[seq_num] = txn_key

        if self.data.timing or self.data.verbose:
            self.data.record_request_event(
                "LEADER_ASSIGNED_SEQUENCE", request, sequence_number=seq_num,
                extra={"ballot_term": self.data.current_ballot.term_id},
            )
        self.data.log(f"[TRACE] Leader assigning seq={seq_num} to {request.client_id}")
        if batch is not None:
            self.data.pending_accepts[seq_num] = time.time()
            batch.append((seq_num, request, phase))
        else:
            self._send_accept_to_backups(seq_num, request)

    def _send_accept_batch(self, batch):
        """Send one ACCEPT batch (list of (seq, request, phase)) to every backup."""
        if not self.data.is_enabled or self.data.is_failed or not batch:
            return
        ballot = self.data.current_ballot
        accepts = [
            consensus_pb2.AcceptMessage(ballot_number=ballot, sequence_number=seq, message=req, phase=phase)
            for seq, req, phase in batch
        ]
        message = consensus_pb2.AcceptBatchMessage(ballot_number=ballot, accepts=accepts)
        for port, stub in self.peer_stubs.items():
            if port != self.data.port:
                self._rpc_async(stub.AcceptBatch, message, port, "ACCEPT_BATCH")
        self.data.log(f"Sent ACCEPT batch of {len(batch)} (seq {batch[0][0]}..{batch[-1][0]})")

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
        self.data.pending_accepts[seq_num] = time.time()

        for port, stub in self.peer_stubs.items():
            if port != self.data.port:
                self._rpc_async(stub.Accept, accept_msg, port, "ACCEPT")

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
        self.data.inflight_requests.clear()
        self.data.pending_accepts.clear()
        self.data.settle_election_timeout()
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
        self.data.inflight_requests.clear()
        self.data.pending_accepts.clear()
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
        """First sequence missing from the committed log below the highest committed one."""
        upper_bound = max(self.data.max_committed_seq, self.data.last_executed_sequence)
        for seq in range(self.data.last_executed_sequence + 1, upper_bound + 1):
            if seq not in self.data.committed_log:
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

            # The phase is a pure function of the request (client_id prefix / cross-shard)
            phase = self._determine_transaction_phase(message)

            # Store as dict with request and phase for 2PC support
            self.data.committed_log[seq] = {"request": message, "phase": phase}
            self.data.note_committed(seq)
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

            # Execute with the entry's real phase and the usual lock/WAL bookkeeping
            verdict = self._execute_entry(request, self._determine_transaction_phase(request))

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

    # Many threads share the GIL (gRPC handlers, workers, the execution thread). The
    # default 5 ms switch interval makes a thread that just finished a DB call wait
    # up to that long to get the GIL back; a shorter interval trades a little
    # switching overhead for much lower execution latency under load.
    sys.setswitchinterval(0.001)

    # PAXOS_PROFILE=1: profile every thread (CPU clock) and dump the stats on SIGTERM
    if os.environ.get("PAXOS_PROFILE") == "1":
        try:
            import yappi
            import signal as _signal
            yappi.set_clock_type("cpu")
            yappi.start(builtins=False)

            def _dump_profile(signum, frame):
                yappi.stop()
                out_dir = f"node_data_{args.port}"
                os.makedirs(out_dir, exist_ok=True)
                with open(os.path.join(out_dir, f"profile_{args.port}.txt"), "w") as f:
                    yappi.get_func_stats().sort("tsub", "desc").print_all(
                        out=f, columns={0: ("name", 90), 1: ("ncall", 10), 2: ("tsub", 10), 3: ("ttot", 10), 4: ("tavg", 10)}
                    )
                    yappi.get_thread_stats().sort("ttot", "desc").print_all(out=f)
                os._exit(0)

            _signal.signal(_signal.SIGTERM, _dump_profile)
        except ImportError:
            print("PAXOS_PROFILE set but yappi is not installed")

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
