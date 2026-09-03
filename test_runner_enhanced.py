#!/usr/bin/env python3
"""
Enhanced Interactive Test Runner with Retry Mechanisms
Implements production-grade retry logic for transactions and balance queries
"""

import sys
import os
import time
import random
import grpc
import signal
import atexit
import subprocess
import threading
import importlib
from concurrent import futures
from csv_test_parser import CSVTestParser
from proto import consensus_pb2, consensus_pb2_grpc
from flush_system import full_flush, restart_nodes
import query_db
from config.cluster_config import ClusterConfig


class PendingTransaction:
    """Tracks a pending transaction waiting for Response."""
    def __init__(self, client_id, sender_id, receiver_id, amount, cluster_id, consistency='linearizable'):
        self.client_id = client_id
        self.sender_id = sender_id
        self.receiver_id = receiver_id
        self.amount = amount
        self.cluster_id = cluster_id
        self.consistency = consistency  # 'linearizable', 'sequential', 'eventual'
        self.timestamp = int(time.time() * 1000)
        self.start_time = time.time()
        self.retry_count = 0
        self.completed = threading.Event()
        self.verdict = None
        self.lock = threading.Lock()


class ClientResponseService(consensus_pb2_grpc.PaxosServiceServicer):
    """gRPC service to receive Response callbacks from leaders."""

    def __init__(self, test_runner):
        self.test_runner = test_runner

    def Response(self, request, context):
        """Handle Response RPC from leader when transaction commits/aborts."""
        result = request.result
        client_id = result.client_id
        verdict = result.verdict  # "success" or "failure" (insufficient balance)
        # The ballot's node id is the port of the leader that answered
        leader_port = result.ballot_number.node_id if result.HasField("ballot_number") else 0

        # Notify test runner of response
        self.test_runner._handle_response(client_id, verdict, leader_port)

        return consensus_pb2.Empty()

    def ResponseBatch(self, request, context):
        """Many replies in one RPC (the leader batches them per execution pass)."""
        for message in request.responses:
            result = message.result
            leader_port = result.ballot_number.node_id if result.HasField("ballot_number") else 0
            self.test_runner._handle_response(result.client_id, result.verdict, leader_port)
        return consensus_pb2.Empty()


class EnhancedTestRunner:
    """
    Enhanced test runner with production-grade retry mechanisms.

    Features:
    - Response callback server for async transaction results
    - Timeout-based retry with multicast
    - Leader tracking per cluster
    - Deduplication via client timestamp
    """

    # Configuration
    REQUEST_TIMEOUT = 5.0  # seconds to wait for response before retry
    SEND_LINGER = 0.003    # seconds the sender waits to batch requests per node
    CLIENT_PORT = 9001     # Port for client's Response RPC server (matches server)

    def __init__(self, csv_file, concurrency=None):
        self.csv_file = csv_file
        self.parser = CSVTestParser(csv_file)
        # Number of transactions the client keeps in flight (each blocks a thread until
        # its reply); override with PAXOS_CLIENT_CONCURRENCY or the constructor argument.
        self.concurrency = int(concurrency or os.environ.get("PAXOS_CLIENT_CONCURRENCY", "50"))
        # quiet: no per-transaction output (benchmarks); outcomes are still counted
        self.quiet = os.environ.get("PAXOS_CLIENT_QUIET", "0") == "1"
        self.verdict_counts = {}  # final verdict -> count for the current set
        self.test_sets = []
        self.active_processes = []
        self._cleanup_done = False

        # Transaction tracking
        self.pending_transactions = {}  # client_id -> PendingTransaction
        self.pending_lock = threading.Lock()
        self.latencies = []  # seconds
        self.total_requests = 0
        self.responses = 0
        self.first_send_time = None
        self.last_response_time = None

        # Track modified accounts in current test set (for PrintDB)
        self.modified_accounts = set()

        # Track last set's transactions for resharding
        self.last_set_transactions = []

        # Nodes that are live in the current set (drives which node is contacted first)
        self.current_live_nodes = set()

        # Clean up custom mappings from previous runs
        self._cleanup_custom_mappings()

        # Leader tracking (cluster_id -> port)
        self.known_leaders = {
            1: 8001,  # Cluster 1 default leader
            2: 8004,  # Cluster 2 default leader
            3: 8007   # Cluster 3 default leader
        }

        # One gRPC channel per node, reused across requests (creating a channel per
        # request cost a connection handshake each time)
        self._channels = {}
        self._channels_lock = threading.Lock()

        # Non-blocking transaction executor
        self.transaction_executor = futures.ThreadPoolExecutor(max_workers=self.concurrency)

        # Outgoing requests are batched per node by a sender thread
        self._outgoing = []
        self._outgoing_lock = threading.Lock()
        self._outgoing_event = threading.Event()
        self._sender_stop = False
        self._sender_thread = threading.Thread(target=self._sender_loop, daemon=True, name="sender")
        self._sender_thread.start()
        self.submitted_futures = []  # Track all submitted transaction futures

        # Start Response RPC server
        self._start_response_server()

        # Register cleanup handlers
        atexit.register(self.cleanup)
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _cleanup_custom_mappings(self):
        """Delete custom shard mapping file to start fresh with default partitioning."""
        mapping_file = ClusterConfig.CUSTOM_MAPPING_FILE
        if os.path.exists(mapping_file):
            try:
                os.remove(mapping_file)
                print(f"Deleted custom mapping file: {mapping_file}")
            except Exception as e:
                print(f"Warning: Could not delete custom mapping file: {e}")

        # Clear in-memory custom mapping
        ClusterConfig._CUSTOM_MAPPING = {}
        print("Starting with default range-based partitioning")

    def _start_response_server(self):
        """Start gRPC server to receive Response callbacks from leaders."""
        self.response_server = grpc.server(futures.ThreadPoolExecutor(max_workers=500))
        consensus_pb2_grpc.add_PaxosServiceServicer_to_server(
            ClientResponseService(self),
            self.response_server
        )
        self.response_server.add_insecure_port(f'[::]:{self.CLIENT_PORT}')
        self.response_server.start()
        print(f"Client Response server listening on port {self.CLIENT_PORT}")

    def _stop_response_server(self):
        """Stop the Response RPC server."""
        if hasattr(self, 'response_server'):
            self.response_server.stop(grace=1)

    def _signal_handler(self, signum, frame):
        """Handle interrupt signals (Ctrl+C, SIGTERM)."""
        print("\n\nReceived interrupt signal, cleaning up...")
        self.cleanup()
        sys.exit(0)

    def cleanup(self):
        """Kill all spawned node processes gracefully."""
        if self._cleanup_done:
            return
        self._cleanup_done = True

        self._sender_stop = True

        # Shutdown transaction executor
        if hasattr(self, 'transaction_executor'):
            print("Shutting down transaction executor...")
            self.transaction_executor.shutdown(wait=False, cancel_futures=True)

        # Stop response server
        self._stop_response_server()

        if self.active_processes:
            print("\n" + "=" * 70)
            print("Cleaning up spawned processes...")
            print("=" * 70)

            for process in self.active_processes:
                try:
                    if process.poll() is None:
                        print(f"  Terminating process PID {process.pid}...")
                        process.terminate()
                        try:
                            process.wait(timeout=2)
                            print(f"  ✓ Process {process.pid} terminated")
                        except subprocess.TimeoutExpired:
                            print(f"  Process {process.pid} didn't terminate, killing...")
                            process.kill()
                            process.wait()
                            print(f"  ✓ Process {process.pid} killed")
                except Exception as e:
                    print(f"  ⚠ Error cleaning up process {process.pid}: {e}")

            self.active_processes.clear()
            print("✓ Cleanup complete")
            print("=" * 70)

    def _handle_response(self, client_id, verdict, leader_port=0):
        """Handle Response callback from leader."""
        cluster_id = None
        with self.pending_lock:
            if client_id in self.pending_transactions:
                txn = self.pending_transactions[client_id]
                cluster_id = txn.cluster_id
                with txn.lock:
                    if not txn.completed.is_set():
                        txn.verdict = verdict
                        txn.completed.set()
                        if verdict == "retry":
                            # The leader skipped it because an account was locked;
                            # not a final outcome, the sender loop re-sends it.
                            txn.retry_count += 1
                        else:
                            if not self.quiet:
                                print(f"  ← Response received: {client_id} → {verdict}")
                            self.verdict_counts[verdict] = self.verdict_counts.get(verdict, 0) + 1
                            latency = time.time() - txn.start_time
                            self.latencies.append(latency)
                            self.responses += 1
                            self.last_response_time = time.time()
        if cluster_id is not None and leader_port:
            self._learn_leader(cluster_id, leader_port)

    def _learn_leader(self, cluster_id, leader_port):
        """Remember which node answered for a cluster so later requests go straight to it."""
        if leader_port not in ClusterConfig.get_cluster_ports(cluster_id):
            return
        if self.known_leaders.get(cluster_id) != leader_port:
            self.known_leaders[cluster_id] = leader_port
            print(f"  ℹ Cluster {cluster_id} leader is n{leader_port - 8000} (port {leader_port})")

    def _initial_target(self, cluster_id):
        """First node to contact for a cluster: the known leader, unless it is not live."""
        port = self.known_leaders.get(cluster_id, ClusterConfig.get_leader_port(cluster_id))
        if self.current_live_nodes:
            live_ports = {8000 + n for n in self.current_live_nodes}
            if port not in live_ports:
                for candidate in ClusterConfig.get_cluster_ports(cluster_id):
                    if candidate in live_ports:
                        return candidate
        return port

    def _get_consistency_level_enum(self, consistency_str):
        """Convert consistency string to protobuf enum value."""
        mapping = {
            'linearizable': consensus_pb2.LINEARIZABLE,
            'sequential': consensus_pb2.CAUSAL,  # Treat sequential as causal (per-client ordering)
            'causal': consensus_pb2.CAUSAL,
            'eventual': consensus_pb2.EVENTUAL
        }
        return mapping.get(consistency_str.lower(), consensus_pb2.LINEARIZABLE)

    def _stub(self, port):
        """Cached stub for a node; channels reconnect on their own after a node restart."""
        with self._channels_lock:
            channel = self._channels.get(port)
            if channel is None:
                channel = grpc.insecure_channel(f"localhost:{port}")
                self._channels[port] = channel
        return consensus_pb2_grpc.PaxosServiceStub(channel)

    def _drop_channel(self, port):
        with self._channels_lock:
            channel = self._channels.pop(port, None)
        if channel is not None:
            try:
                channel.close()
            except Exception:
                pass

    def reset_channels(self):
        """Forget every cached channel (call after the nodes were restarted)."""
        for port in list(self._channels):
            self._drop_channel(port)

    def _send_request_to_node(self, port, sender_id, receiver_id, amount, client_id, timestamp, consistency='linearizable'):
        """Queue a Request for a node; a sender thread ships queued requests to each
        node as one RequestBatch RPC (a few per millisecond under load)."""
        request = consensus_pb2.RequestMessage(
            client_id=client_id,
            transaction=consensus_pb2.Transaction(
                sender_id=str(sender_id), receiver_id=str(receiver_id), amount=amount
            ),
            timestamp=timestamp,
            consistency_level=self._get_consistency_level_enum(consistency),
        )
        with self._outgoing_lock:
            self._outgoing.append((port, request))
        self._outgoing_event.set()
        return True

    def _sender_loop(self):
        """Ship queued requests, grouped by node, as RequestBatch RPCs."""
        from collections import defaultdict
        while not self._sender_stop:
            if not self._outgoing_event.wait(timeout=0.05):
                continue
            time.sleep(self.SEND_LINGER)  # let a few more requests accumulate
            with self._outgoing_lock:
                items = list(self._outgoing)
                self._outgoing.clear()
                self._outgoing_event.clear()
            by_port = defaultdict(list)
            for port, request in items:
                by_port[port].append(request)
            for port, requests in by_port.items():
                try:
                    self._stub(port).RequestBatch(
                        consensus_pb2.RequestBatchMessage(requests=requests), timeout=3.0
                    )
                except Exception as e:
                    print(f"  ⚠ Failed to send {len(requests)} request(s) to port {port}: {e}")
                    self._drop_channel(port)

    def send_transaction_with_retry(self, sender_id, receiver_id, amount, client_id, consistency='linearizable', max_retry_time=25.0):
        """
        Send transaction with retry mechanism.

        Algorithm:
        1. Send to last known leader, start timer
        2. If Response received → done
        3. If timeout → multicast to all replicas in cluster, retry
        4. Repeat until Response received OR max_retry_time exceeded

        Args:
            consistency: Consistency level ('linearizable', 'sequential', 'eventual')
            max_retry_time: Maximum time (seconds) to retry before giving up
        """
        cluster_id = ClusterConfig.get_cluster_for_account(sender_id)

        # Create pending transaction with consistency level
        txn = PendingTransaction(client_id, sender_id, receiver_id, amount, cluster_id, consistency)

        with self.pending_lock:
            self.pending_transactions[client_id] = txn
            self.total_requests += 1
            if self.first_send_time is None:
                self.first_send_time = time.time()

        try:
            # Record start time for deadline
            start_time = time.time()

            # Initial attempt to leader
            leader_port = self._initial_target(cluster_id)
            consistency_label = f" [{consistency}]" if consistency != 'linearizable' else ""
            if not self.quiet:
                print(f"  → Sending to leader port {leader_port}{consistency_label} (attempt 1)")
            self._send_request_to_node(leader_port, sender_id, receiver_id, amount,
                                      client_id, txn.timestamp, consistency)

            # Wait for response with timeout and retry until deadline
            while True:
                # Check if we've exceeded max retry time
                elapsed = time.time() - start_time
                if elapsed >= max_retry_time:
                    print(f"  ⏱ Max retry time ({max_retry_time}s) exceeded - giving up")
                    with self.pending_lock:
                        self.verdict_counts["timeout"] = self.verdict_counts.get("timeout", 0) + 1
                    return "TIMEOUT"

                # Wait for response
                remaining_time = min(self.REQUEST_TIMEOUT, max_retry_time - elapsed)
                if txn.completed.wait(timeout=remaining_time):
                    if txn.verdict == "retry":
                        # Skipped by the leader (an account was locked): back off briefly
                        # and re-send the same request; same id and timestamp, so the
                        # leader's deduplication still applies.
                        txn.completed.clear()
                        txn.verdict = None
                        time.sleep(random.uniform(0.02, 0.08) * min(txn.retry_count, 5))
                        self._send_request_to_node(self._initial_target(cluster_id), sender_id, receiver_id,
                                                  amount, client_id, txn.timestamp, consistency)
                        continue
                    # Response received!
                    if self.quiet:
                        return txn.verdict
                    if txn.verdict == "success":
                        print(f"  ✓ Transaction {sender_id} → {receiver_id}: {amount} (SUCCESS{consistency_label})")
                    elif txn.verdict == "aborted":
                        print(f"  ✗ Transaction {sender_id} → {receiver_id}: {amount} (ABORTED - 2PC coordination issue)")
                    elif txn.verdict == "failure":
                        print(f"  ✗ Transaction {sender_id} → {receiver_id}: {amount} (FAILED - Insufficient balance)")
                    else:
                        print(f"  ✗ Transaction {sender_id} → {receiver_id}: {amount} ({txn.verdict.upper()})")
                    return txn.verdict

                # Check deadline again before retrying
                if time.time() - start_time >= max_retry_time:
                    print(f"  ⏱ Max retry time ({max_retry_time}s) exceeded - giving up")
                    with self.pending_lock:
                        self.verdict_counts["timeout"] = self.verdict_counts.get("timeout", 0) + 1
                    return "TIMEOUT"

                # Timeout - retry with multicast
                txn.retry_count += 1
                # Suppress timeout/multicast logging - too verbose for continuous retries
                # print(f"  ⏱ Timeout - multicasting to cluster {cluster_id} (attempt {txn.retry_count + 1})")

                # Multicast to all replicas in the cluster
                cluster_ports = ClusterConfig.get_cluster_ports(cluster_id)
                for port in cluster_ports:
                    self._send_request_to_node(port, sender_id, receiver_id, amount,
                                              client_id, txn.timestamp, consistency)

        finally:
            # Clean up pending transaction
            with self.pending_lock:
                self.pending_transactions.pop(client_id, None)

    def load_tests(self):
        """Load and parse test sets from CSV file."""
        print("=" * 70)
        print("Loading Test Sets from CSV")
        print("=" * 70)

        self.test_sets = self.parser.parse()

        print(f"\nLoaded {len(self.test_sets)} test set(s):")
        for test_set in self.test_sets:
            print(f"  - Set {test_set.set_number}: {len(test_set.commands)} commands, "
                  f"live nodes={test_set.live_nodes}")
        print()

    def disable_node(self, node_id, silent=False):
        """Send DisableNode RPC to a node."""
        port = 8000 + node_id

        try:
            channel = grpc.insecure_channel(f"localhost:{port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)
            stub.DisableNode(consensus_pb2.DisableNodeMessage())
            channel.close()
            if not silent:
                print(f"  ✓ Disabled node n{node_id} (port {port})")
            return True

        except Exception as e:
            if not silent:
                print(f"  ✗ Disable command failed: {e}")
            return False

    def fail_node(self, node_id):
        """Send F(ni) command to fail a node."""
        self.current_live_nodes.discard(node_id)
        return self.disable_node(node_id, silent=False)

    def recover_node(self, node_id):
        """Send R(ni) command to recover a node."""
        port = 8000 + node_id

        try:
            channel = grpc.insecure_channel(f"localhost:{port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)
            stub.EnableNode(consensus_pb2.EnableNodeMessage())
            channel.close()
            self.current_live_nodes.add(node_id)
            print(f"  ✓ Recovered node n{node_id} (port {port})")
            return True

        except Exception as e:
            print(f"  ✗ Recover command failed: {e}")
            return False

    def query_balance(self, account_id, consistency='linearizable'):
        """Read-only transaction: ask the cluster leader for the balance (no consensus).

        The request goes to the known leader first; on no reply it is retried against
        the other nodes of the cluster (which relay to the leader) until the timeout.
        """
        start_time = time.time()
        cluster_id = ClusterConfig.get_cluster_for_account(account_id)
        level = self._get_consistency_level_enum(consistency)
        consistency_label = f" [{consistency}]" if consistency != 'linearizable' else ""

        first = self._initial_target(cluster_id)
        ports = [first] + [p for p in ClusterConfig.get_cluster_ports(cluster_id) if p != first]
        query = consensus_pb2.BalanceQueryRequest(account_id=str(account_id), consistency_level=level)

        result = None
        deadline = time.time() + self.REQUEST_TIMEOUT
        while result is None and time.time() < deadline:
            for port in ports:
                try:
                    response = self._stub(port).QueryBalance(query, timeout=3.0)
                except Exception:
                    self._drop_channel(port)
                    continue
                if response.success:
                    result = response
                    break
            if result is None:
                time.sleep(0.2)

        latency = time.time() - start_time
        with self.pending_lock:
            self.total_requests += 1
            if self.first_send_time is None:
                self.first_send_time = start_time
            if result is not None:
                self.latencies.append(latency)
                self.responses += 1
                self.last_response_time = time.time()

        if result is not None:
            self._learn_leader(cluster_id, result.leader_port)
            note = " (account locked, value may change)" if result.message == "LOCKED" else ""
            print(f"  Balance({account_id}){consistency_label} = {result.balance}"
                  f"  [leader n{result.leader_port - 8000}, {latency * 1000:.1f} ms]{note}")
        else:
            print(f"  Balance({account_id}){consistency_label}: no reply from cluster {cluster_id} "
                  f"within {self.REQUEST_TIMEOUT}s")
        return result.balance if result is not None else None

    def execute_command(self, command, client_id_prefix):
        """Execute a single command (transaction, F/R, or balance query)."""

        if command.command_type == 'transaction':
            sender = command.data['sender']
            receiver = command.data['receiver']
            amount = command.data['amount']
            consistency = command.data.get('consistency', 'linearizable')

            client_id = f"{client_id_prefix}_txn_{sender}_{receiver}_{amount}"
            return self.send_transaction_with_retry(sender, receiver, amount, client_id, consistency)

        elif command.command_type == 'fail':
            node_id = command.data['node_id']
            self.fail_node(node_id)
            return "F"

        elif command.command_type == 'recover':
            node_id = command.data['node_id']
            self.recover_node(node_id)
            return "R"

        elif command.command_type == 'balance_query':
            account_id = command.data['account_id']
            consistency = command.data.get('consistency', 'linearizable')
            self.query_balance(account_id, consistency)
            return "QUERY"

    def execute_command_with_timeout(self, command, client_id_prefix, timeout=30.0):
        """
        Execute a command with timeout support.
        Returns result or "TIMEOUT" if execution exceeds timeout.
        """
        try:
            # Use ThreadPoolExecutor to run with timeout
            with futures.ThreadPoolExecutor(max_workers=1) as executor:
                future = executor.submit(self.execute_command, command, client_id_prefix)
                try:
                    result = future.result(timeout=timeout)
                    return result
                except futures.TimeoutError:
                    print(f"  ⏱ TIMEOUT after {timeout}s - skipping command")
                    return "TIMEOUT"
        except Exception as e:
            print(f"  ❌ Error executing command: {e}")
            return "ERROR"

    def start_nodes(self, live_nodes):
        """Start the specified live nodes and track their processes."""
        print(f"\nStarting live nodes: {live_nodes}")

        ports = [8000 + node_id for node_id in live_nodes]

        # Start nodes and track processes
        processes = restart_nodes(ports)
        if processes:
            self.active_processes.extend(processes)

    def execute_batch_concurrent(self, batch, batch_num, cmd_start_num):
        """
        Execute a batch of commands with NON-BLOCKING orchestration.

        Strategy:
        - Transactions: Submit to background executor, DON'T WAIT
        - F/R commands: Execute sequentially and WAIT (they affect system state)
        - Balance queries: Execute and wait (quick operations)

        Returns: Number of commands processed
        """
        # Separate commands by type
        transactions = []
        fr_commands = []
        other_commands = []

        for idx, command in enumerate(batch):
            if command.command_type == 'transaction':
                transactions.append((idx, command))
            elif command.command_type in ['fail', 'recover']:
                fr_commands.append((idx, command))
            else:
                other_commands.append((idx, command))

        # Execute F/R commands sequentially first (they affect topology)
        # MUST wait for these to complete before proceeding
        for idx, command in fr_commands:
            cmd_num = cmd_start_num + idx
            print(f"[{cmd_num}] {command}")
            client_id = f"batch{batch_num}_cmd{cmd_num}"
            result = self.execute_command(command, client_id)
            # Small delay after F/R to let system stabilize
            time.sleep(0.5)

        # Submit transactions to background executor - DON'T WAIT
        if transactions:
            print(f"\n→ Submitting {len(transactions)} transactions (non-blocking)...")
            for idx, command in transactions:
                cmd_num = cmd_start_num + idx
                if not self.quiet:
                    print(f"[{cmd_num}] {command} [SUBMITTED]")
                client_id = f"batch{batch_num}_cmd{cmd_num}"

                # Track modified accounts for PrintDB and transactions for resharding
                if command.command_type == 'transaction':
                    sender_id = command.data['sender']
                    receiver_id = command.data['receiver']
                    amount = command.data['amount']
                    self.modified_accounts.add(sender_id)
                    self.modified_accounts.add(receiver_id)

                    # Store full transaction for resharding
                    self.last_set_transactions.append({
                        "sender": sender_id,
                        "receiver": receiver_id,
                        "amount": amount
                    })

                # Submit to persistent executor - returns immediately
                future = self.transaction_executor.submit(
                    self.execute_command,
                    command,
                    client_id
                )
                # Track future for later collection
                self.submitted_futures.append((future, cmd_num, command))

            print(f"✓ {len(transactions)} transactions submitted, moving on...\n")

        # Execute balance queries (wait for these - they're quick)
        if other_commands:
            print(f"→ Executing {len(other_commands)} queries...")
            for idx, command in other_commands:
                cmd_num = cmd_start_num + idx
                print(f"[{cmd_num}] {command}")
                client_id = f"batch{batch_num}_cmd{cmd_num}"
                self.execute_command(command, client_id)

        return len(batch)

    def batch_commands_by_fr(self, commands):
        """
        Batch commands respecting F/R order boundaries.
        Returns list of batches where each batch can be executed in parallel.
        F and R commands create batch boundaries.
        """
        batches = []
        current_batch = []

        for command in commands:
            if command.command_type in ['fail', 'recover']:
                # F/R commands create boundaries
                if current_batch:
                    batches.append(current_batch)
                    current_batch = []
                # F/R command goes in its own batch
                batches.append([command])
            else:
                # Transactions and queries can be batched together
                current_batch.append(command)

        # Add remaining commands
        if current_batch:
            batches.append(current_batch)

        return batches

    def execute_test_set(self, test_set):
        """
        Execute a single test set with F/R command order preservation.
        """
        print("=" * 70)
        print(f"Executing Test Set {test_set.set_number}")
        print("=" * 70)
        print(f"Live Nodes: {test_set.live_nodes}")
        print(f"Commands: {len(test_set.commands)}\n")

        # Batch commands by F/R boundaries
        batches = self.batch_commands_by_fr(test_set.commands)
        print(f"Grouped into {len(batches)} batch(es) for F/R order preservation\n")

        cmd_count = 0
        # Reset perf counters and modified accounts tracker
        self.latencies = []
        self.responses = 0
        self.total_requests = 0
        self.first_send_time = None
        self.last_response_time = None
        self.modified_accounts.clear()  # Reset for this test set
        self.last_set_transactions.clear()  # Reset for this test set
        self.verdict_counts = {}
        self.current_live_nodes = set(test_set.live_nodes)

        # Execute batches with concurrent execution
        for batch_num, batch in enumerate(batches, 1):
            print(f"--- Batch {batch_num} ({len(batch)} command(s)) ---")

            # Execute batch concurrently
            num_processed = self.execute_batch_concurrent(batch, batch_num, cmd_count + 1)
            cmd_count += num_processed

            # Brief pause between batches
            print(f"✓ Batch {batch_num} completed\n")
            time.sleep(0.5)

        print(f"✓ Test Set {test_set.set_number} completed")

        # Don't wait for pending transactions - show menu immediately
        # User can check performance with 'p' option in menu
        # self._wait_for_pending_transactions()
        # self._print_performance()

    def _wait_for_pending_transactions(self):
        """Wait for all submitted background transactions to complete."""
        if not self.submitted_futures:
            return

        print(f"\n→ Waiting for {len(self.submitted_futures)} background transactions to complete...")
        completed = 0
        failed = 0
        timeout_count = 0

        for future, cmd_num, command in self.submitted_futures:
            try:
                # Wait for this future with timeout
                result = future.result(timeout=60.0)
                if result == "TIMEOUT":
                    timeout_count += 1
                    print(f"  [{cmd_num}] TIMEOUT")
                elif result == "success":
                    completed += 1
                else:
                    failed += 1
            except futures.TimeoutError:
                timeout_count += 1
                print(f"  [{cmd_num}] TIMEOUT (future wait)")
            except Exception as e:
                failed += 1
                print(f"  [{cmd_num}] ERROR: {e}")

        print(f"\n✓ Background transactions complete:")
        print(f"  Success: {completed}")
        print(f"  Failed: {failed}")
        print(f"  Timeout: {timeout_count}")

        # Clear futures for next test set
        self.submitted_futures = []

    def _print_performance(self):
        """Print throughput and latency stats for the last run window."""
        if self.first_send_time is None or self.last_response_time is None:
            print("\n=== Performance ===")
            print("  No completed responses; throughput/latency unavailable")
            print("===================\n")
            return
        elapsed = self.last_response_time - self.first_send_time
        resp = self.responses
        throughput = resp / elapsed if elapsed > 0 else 0.0
        latencies_ms = [l * 1000 for l in self.latencies]
        avg_lat = sum(latencies_ms) / len(latencies_ms) if latencies_ms else 0.0
        p95 = 0.0
        if latencies_ms:
            sorted_lat = sorted(latencies_ms)
            idx = int(0.95 * (len(sorted_lat) - 1))
            p95 = sorted_lat[idx]
        print("\n=== Performance ===")
        print(f"  Requests sent     : {self.total_requests}")
        print(f"  Responses received: {resp}")
        print(f"  Elapsed (s)       : {elapsed:.3f}")
        print(f"  Throughput (ops/s): {throughput:.2f}")
        print(f"  Avg latency (ms)  : {avg_lat:.2f}")
        print(f"  p95 latency (ms)  : {p95:.2f}")
        print("===================\n")

    def show_initial_set_menu(self, set_number):
        """Show menu before processing a test set."""
        while True:
            print("\n" + "=" * 70)
            print(f"TEST SET {set_number}")
            print("=" * 70)
            print("  n - Next (process this test set)")
            print("  s - Skip (skip this test set)")
            print("  x - Jump to specific set number")
            print("  q - Quit (exit test runner)")
            print("=" * 70)

            choice = input("\nEnter choice: ").strip().lower()

            if choice == 'n':
                return 'process'
            elif choice == 's':
                return 'skip'
            elif choice == 'x':
                return 'jump'
            elif choice == 'q':
                return 'quit'
            else:
                print("Invalid choice. Please enter n/s/x/q")

    def print_balance_menu(self):
        """PrintBalance: Query and display balance for a specific account."""
        account_id_str = input("Enter account ID: ").strip()
        try:
            account_id = int(account_id_str)
            cluster_id = ClusterConfig.get_cluster_for_account(account_id)
            cluster_ports = ClusterConfig.get_cluster_ports(cluster_id)

            print(f"\n=== PrintBalance({account_id}) ===")
            print(f"Account {account_id} is in Cluster {cluster_id}")

            balances = []
            for port in cluster_ports:
                node_id = port - 8000
                try:
                    from query_db import get_balance_from_node
                    balance = get_balance_from_node(cluster_id, node_id, account_id)
                    balances.append(f"n{node_id}: {balance}")
                except Exception as e:
                    balances.append(f"n{node_id}: ERROR")

            print("Output: " + ", ".join(balances))
        except ValueError:
            print("Invalid account ID. Please enter a number.")
        except Exception as e:
            print(f"Error: {e}")

    def print_db_menu(self):
        """PrintDB: Print all modified balances from all 9 nodes."""
        print("\n=== PrintDB (All Modified Accounts from Last Set) ===")

        if not self.modified_accounts:
            print("No accounts were modified in the last test set.")
            return

        print(f"Modified accounts: {sorted(self.modified_accounts)}")
        print("Querying all 9 nodes...\n")

        # Query each modified account from all 9 nodes
        from query_db import get_balance_from_node

        all_nodes = [1, 2, 3, 4, 5, 6, 7, 8, 9]

        for account_id in sorted(self.modified_accounts):
            cluster_id = ClusterConfig.get_cluster_for_account(account_id)
            print(f"\nAccount {account_id} (Cluster {cluster_id}):")

            balances = []
            for node_id in all_nodes:
                node_cluster_id = ClusterConfig.get_cluster_for_node(node_id)
                try:
                    balance = get_balance_from_node(node_cluster_id, node_id, account_id)
                    if balance is not None:
                        balances.append(f"  n{node_id}: {balance}")
                    else:
                        balances.append(f"  n{node_id}: -")
                except Exception as e:
                    balances.append(f"  n{node_id}: ERROR")

            for bal in balances:
                print(bal)

    def print_view_menu(self):
        """PrintView: Display all New-View messages with raw RPC payloads."""
        print("\n=== PrintView (New-View Messages from Last Set) ===")
        print("Reading raw RPC payloads from request_log.json files...\n")

        import os
        import glob
        import json
        from datetime import datetime

        records = []
        # Nodes append one JSON object per line (request_log.jsonl); older runs wrote a JSON array
        log_files = glob.glob("node_data_*/request_log.jsonl") + glob.glob("node_data_*/request_log.json")

        def read_entries(path):
            with open(path, 'r') as f:
                if path.endswith(".jsonl"):
                    for line in f:
                        line = line.strip()
                        if line:
                            yield json.loads(line)
                else:
                    for entry in json.load(f):
                        yield entry

        for log_file in sorted(log_files):
            # Extract node port from path (node_data_8001 -> 8001)
            node_dir = os.path.dirname(log_file)
            port = node_dir.split('_')[-1] if '_' in node_dir else '?'

            try:
                    for entry in read_entries(log_file):
                        event = entry.get("event")
                        if event not in {"NEW_VIEW_SENT", "NEW_VIEW_RECEIVED"}:
                            continue
                        ts_str = entry.get("timestamp") or "-"
                        try:
                            ts_key = datetime.fromisoformat(ts_str)
                        except Exception:
                            ts_key = None
                        records.append((ts_key, ts_str, port, entry))
            except Exception:
                pass

        if not records:
            print("No NEW-VIEW messages found in request_log.json files.")
            return

        # Sort by timestamp
        records.sort(key=lambda item: (item[0] or datetime.min, item[1]))

        print(f"Found {len(records)} NEW-VIEW messages:\n")
        for idx, (_, ts, port, entry) in enumerate(records, 1):
            event = entry.get("event")
            extra = entry.get("extra", {})
            ballot_term = extra.get("ballot_term")
            ballot_node = extra.get("ballot_node")
            raw_payload = extra.get("raw_payload")

            print(f"{idx}. [{ts}] node={port} event={event} ballot=({ballot_term}, {ballot_node})")

            # Show raw RPC payload if available
            if raw_payload:
                print("    --- Raw RPC Payload ---")
                print(f"    ballot_number: {raw_payload.get('ballot_number')}")
                print(f"    checkpoint_sequence: {raw_payload.get('checkpoint_sequence')}")
                raw_accepted = raw_payload.get("accepted_messages", [])
                if raw_accepted:
                    print(f"    accepted_messages ({len(raw_accepted)}):")
                    for i, rmsg in enumerate(raw_accepted):
                        print(f"      [{i}] ballot_number: {rmsg.get('ballot_number')}")
                        print(f"          sequence_number: {rmsg.get('sequence_number')}")
                        print(f"          backup_node_id: {rmsg.get('backup_node_id')}")
                        print(f"          phase: {repr(rmsg.get('phase'))}")
                        msg_data = rmsg.get("message")
                        if msg_data:
                            print(f"          message.client_id: {msg_data.get('client_id')}")
                            print(f"          message.timestamp: {msg_data.get('timestamp')}")
                            txn = msg_data.get("transaction")
                            if txn:
                                print(f"          message.transaction: {txn}")
                        else:
                            print("          message: None")
                else:
                    print("    accepted_messages: []")
                print("    --------------------------")
            else:
                # Fallback for older logs without raw_payload
                accepted = extra.get("accepted_messages", [])
                if accepted:
                    for msg in accepted:
                        seq = msg.get("sequence_number")
                        client_id = msg.get("client_id")
                        sender = msg.get("sender")
                        receiver = msg.get("receiver")
                        amount = msg.get("amount")
                        print(f"    seq={seq}, client={client_id}, txn={sender}->{receiver}:{amount}")
                else:
                    print("    (no accepted messages)")

    def print_reshard_menu(self):
        """PrintReshard: Trigger resharding based on last test set."""
        print("\n" + "=" * 70)
        print("=== PrintReshard ===")
        print("=" * 70)

        if not self.last_set_transactions:
            print("⚠️  No transactions in last test set - nothing to reshard")
            print("   Run a test set first, then call PrintReshard.")
            return

        print(f"Analyzing {len(self.last_set_transactions)} transactions from last set...")
        print("This may take a moment...\n")

        from resharding.reshard_coordinator import ReshardCoordinator

        try:
            coordinator = ReshardCoordinator()
            result = coordinator.execute_reshard(self.last_set_transactions)

            print("=" * 70)

            if result.get('rollback', False):
                # Migrations failed - rollback occurred
                print("⚠️  Resharding Rolled Back!")
                print("=" * 70)
                print(f"   {result.get('error', 'Unknown error')}")
                print(f"   Accounts attempted: {result['requested']}")
                print(f"   Successfully migrated: {result['moved']}")
                print(f"   Failed migrations: {len(result['failed'])}")

                # Show edge cut metrics even on rollback
                print(f"\n📊 Edge Cut Metrics (not applied):")
                print(f"   Cross-cluster txns (before): {result.get('edge_cuts_before', 0)}")
                print(f"   Cross-cluster txns (after):  {result.get('edge_cuts_after', 0)}")
                print(f"   Reduction: {result.get('edge_cut_reduction_pct', 0):.1f}%")

                print(f"\n❌ Failed migrations:")
                for acct, src, dst, reason in result['failed'][:10]:  # Show first 10
                    print(f"      Account {acct}: C{src} → C{dst} ({reason})")
                if len(result['failed']) > 10:
                    print(f"      ... and {len(result['failed']) - 10} more")
                print(f"\n💾 Old mapping retained (no changes saved)")
            else:
                # All migrations succeeded
                print("✅ Resharding Complete!")
                print("=" * 70)
                print(f"   Accounts in transaction set: {result.get('accounts_in_set', 0)}")
                print(f"   Accounts migrated: {result['moved']}/{result['requested']}")

                # Show edge cut metrics
                print(f"\n📊 Edge Cut Metrics:")
                print(f"   Cross-cluster txns (before): {result.get('edge_cuts_before', 0)}")
                print(f"   Cross-cluster txns (after):  {result.get('edge_cuts_after', 0)}")
                print(f"   Reduction: {result.get('edge_cut_reduction_pct', 0):.1f}%")

                # Explain what happened
                if result['requested'] == 0:
                    print(f"\n💡 No migrations needed - transactions are already optimally placed")
                    print(f"   (All transactions are intra-cluster)")

                if result.get('mapping_size', 0) > 0:
                    print(f"\n💾 New mapping saved to: current_shard_mapping.json")
                    print(f"   Future test sets will use the new partitioning.")
                else:
                    print(f"\n💾 No new mapping created (using default range-based partitioning)")

            print("=" * 70)

        except Exception as e:
            print("=" * 70)
            print(f"❌ Resharding failed: {e}")
            print("=" * 70)
            import traceback
            traceback.print_exc()

    def run_smallbank_benchmark(self):
        """Run SmallBank benchmark with user-specified parameters."""
        print("\n" + "=" * 70)
        print("=== SmallBank Benchmark ===")
        print("=" * 70)

        # Import SmallBank generator functions
        from benchmark.smallbank_generator import generate_workload, write_csv

        # Prompt for parameters
        try:
            num_txns_str = input("Number of transactions [100]: ").strip()
            num_txns = int(num_txns_str) if num_txns_str else 100

            rw_pct_str = input("% of RW transactions (0-100) [80]: ").strip()
            rw_pct = float(rw_pct_str) / 100.0 if rw_pct_str else 0.8
            rw_pct = max(0.0, min(1.0, rw_pct))

            cross_shard_str = input("% of RW that must be cross-shard (0-100) [10]: ").strip()
            cross_shard_pct = float(cross_shard_str) / 100.0 if cross_shard_str else 0.1
            cross_shard_pct = max(0.0, min(1.0, cross_shard_pct))

            skew_str = input("Degree of skewness (0=uniform, 1=highly skewed) [0]: ").strip()
            skew = float(skew_str) if skew_str else 0.0
            skew = max(0.0, min(1.0, skew))

        except ValueError:
            print("Invalid input. Please enter valid numbers.")
            return

        # Display configuration
        print("\nConfiguration:")
        print(f"  Transactions: {num_txns}")
        print(f"  RW%: {rw_pct*100:.1f}%")
        print(f"  Cross-shard% (of RW): {cross_shard_pct*100:.1f}%")
        print(f"  Skewness: {skew}")

        # Generate workload
        print("\nGenerating workload...")
        commands = generate_workload(
            num_transactions=num_txns,
            read_write_pct=rw_pct,
            cross_shard_pct=cross_shard_pct,
            skew=skew
        )

        # Write to temporary CSV
        temp_csv = "benchmark/temp_smallbank.csv"
        write_csv(commands, temp_csv)
        print(f"Generated {len(commands)} commands → {temp_csv}")

        # Parse the CSV into a test set
        from csv_test_parser import CSVTestParser
        parser = CSVTestParser(temp_csv)
        test_sets = parser.parse()

        if not test_sets:
            print("Error: Failed to parse generated workload")
            return

        benchmark_set = test_sets[0]

        # Ask if user wants to proceed
        proceed = input("\nProceed with benchmark? (y/n) [y]: ").strip().lower()
        if proceed and proceed != 'y':
            print("Benchmark cancelled.")
            return

        # FLUSH system state before benchmark
        print("\nFLUSHing system state...")
        all_ports = [8001, 8002, 8003, 8004, 8005, 8006, 8007, 8008, 8009]
        processes = full_flush(restart=True, ports=all_ports)
        if processes:
            self.active_processes.extend(processes)
        self.reset_channels()

        # Wait for nodes to start
        time.sleep(2.0)

        # Ensure all 9 nodes are live (SmallBank uses all nodes)
        print("✓ All 9 nodes initialized for benchmark")

        # Execute the benchmark
        print("\n" + "=" * 70)
        print("Running SmallBank Benchmark...")
        print("=" * 70)

        self.execute_test_set(benchmark_set)

        # Show performance metrics
        print("\n" + "=" * 70)
        print("Benchmark Complete!")
        print("=" * 70)
        self._print_performance()

        print("\nReturning to interactive menu...")

    def show_interactive_menu(self):
        """Show interactive menu between test sets."""
        while True:
            # Display menu options every time
            print("\n" + "=" * 70)
            print("INTERACTIVE MENU")
            print("=" * 70)
            print("  n - Next set (continue to next test set)")
            print("  x - Jump to specific set number")
            print("  b - PrintBalance (query balance for specific account)")
            print("  d - PrintDB (print all modified balances from last set)")
            print("  v - PrintView (show New-View messages from last set)")
            print("  p - Performance (show throughput and latency stats)")
            print("  s - SmallBank Benchmark (run configurable workload)")
            print("  r - PrintReshard (trigger resharding - not yet implemented)")
            print("  q - Quit (exit test runner)")
            print("=" * 70)

            choice = input("\nEnter choice: ").strip().lower()

            if choice == 'n':
                return 'next'
            elif choice == 'x':
                return 'jump'
            elif choice == 'b':
                self.print_balance_menu()
                # Menu will be displayed again in next loop iteration
            elif choice == 'd':
                self.print_db_menu()
                # Menu will be displayed again in next loop iteration
            elif choice == 'v':
                self.print_view_menu()
                # Menu will be displayed again in next loop iteration
            elif choice == 'p':
                self._print_performance()
                # Menu will be displayed again in next loop iteration
            elif choice == 's':
                self.run_smallbank_benchmark()
                # Menu will be displayed again in next loop iteration
            elif choice == 'r':
                self.print_reshard_menu()
                # Menu will be displayed again in next loop iteration
            elif choice == 'q':
                return 'quit'
            else:
                print("Invalid choice. Please enter n/x/b/d/v/p/s/r/q")
                # Menu will be displayed again in next loop iteration

    def run_interactive(self):
        """Run test sets interactively with enhanced menu system."""
        self.load_tests()

        current_set_index = 0

        while current_set_index < len(self.test_sets):
            test_set = self.test_sets[current_set_index]

            # Show menu before each set
            response = self.show_initial_set_menu(test_set.set_number)

            if response == 'skip':
                print(f"\nSkipping Test Set {test_set.set_number}")
                current_set_index += 1
                continue
            elif response == 'quit':
                print("\nExiting test runner")
                break
            elif response == 'jump':
                # Ask which set to jump to
                try:
                    target_set = int(input("Jump to set number: ").strip())
                    target_index = None
                    for i, ts in enumerate(self.test_sets):
                        if ts.set_number == target_set:
                            target_index = i
                            break
                    if target_index is not None:
                        current_set_index = target_index
                        print(f"Jumping to Test Set {target_set}")
                        continue
                    else:
                        print(f"Set {target_set} not found")
                        continue
                except ValueError:
                    print("Invalid set number")
                    continue
            # response == 'process', continue to execute the set

            # FLUSH before each set to ensure clean state
            print("\nFLUSHing system state...")
            all_ports = [8001, 8002, 8003, 8004, 8005, 8006, 8007, 8008, 8009]
            processes = full_flush(restart=True, ports=all_ports)
            if processes:
                self.active_processes.extend(processes)
            self.reset_channels()

            # Wait for nodes to start, then disable nodes not in live_nodes
            time.sleep(2.0)
            disabled_nodes = [nid for nid in [1,2,3,4,5,6,7,8,9] if nid not in test_set.live_nodes]
            if disabled_nodes:
                print(f"Disabling nodes not in live set: {disabled_nodes}")
                for node_id in disabled_nodes:
                    self.disable_node(node_id, silent=True)
                time.sleep(0.5)
                print(f"✓ Nodes initialized (Live: {test_set.live_nodes}, Disabled: {disabled_nodes})")

            # Execute the test set
            self.execute_test_set(test_set)

            # Show interactive menu after set completes
            while True:
                action = self.show_interactive_menu()

                if action == 'next':
                    current_set_index += 1
                    break  # Exit menu loop, continue to next set
                elif action == 'jump':
                    set_num_str = input("Enter set number to jump to: ").strip()
                    try:
                        target_set_num = int(set_num_str)
                        # Find index of target set
                        found = False
                        for idx, ts in enumerate(self.test_sets):
                            if ts.set_number == target_set_num:
                                current_set_index = idx
                                found = True
                                break
                        if found:
                            print(f"Jumping to Set {target_set_num}")
                            break  # Exit menu loop
                        else:
                            print(f"Set {target_set_num} not found.")
                    except ValueError:
                        print("Invalid set number.")
                elif action == 'quit':
                    print("Exiting test runner")
                    return
                # For b/d/v/p/r, menu continues (they're handled in show_interactive_menu)

        print("\n" + "=" * 70)
        print("All test sets completed!")
        print("=" * 70)


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 test_runner_enhanced.py <csv_file>")
        print("\nExample:")
        print("  python3 test_runner_enhanced.py sample-testcases.csv")
        sys.exit(1)

    csv_file = sys.argv[1]
    runner = EnhancedTestRunner(csv_file)
    runner.run_interactive()


if __name__ == "__main__":
    main()
