#!/usr/bin/env python3
"""
Interactive Test Runner for Paxos-2PC System
Reads CSV test input and executes test sets with user prompting
"""

import sys
import time
import grpc
import signal
import atexit
import subprocess
import threading
from concurrent import futures
from csv_test_parser import CSVTestParser
from proto import consensus_pb2, consensus_pb2_grpc
from flush_system import full_flush, restart_nodes
from query_db import print_balance, print_db
from config.cluster_config import ClusterConfig


class TestRunner:
    """Interactive test runner for CSV-based test inputs."""

    def __init__(self, csv_file):
        self.csv_file = csv_file
        self.parser = CSVTestParser(csv_file)
        self.test_sets = []
        self.active_processes = []  # Track spawned node processes
        self._cleanup_done = False  # Prevent double cleanup

        # Register cleanup handlers
        atexit.register(self.cleanup)
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        """Handle interrupt signals (Ctrl+C, SIGTERM)."""
        print("\n\nReceived interrupt signal, cleaning up...")
        self.cleanup()
        sys.exit(0)

    def cleanup(self):
        """Kill all spawned node processes gracefully."""
        # Prevent double cleanup
        if self._cleanup_done:
            return
        self._cleanup_done = True

        if self.active_processes:
            print("\n" + "=" * 70)
            print("Cleaning up spawned processes...")
            print("=" * 70)

            for process in self.active_processes:
                try:
                    if process.poll() is None:  # Process still running
                        print(f"  Terminating process PID {process.pid}...")
                        process.terminate()
                        try:
                            process.wait(timeout=2)  # Wait up to 2 seconds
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

    def send_transaction(self, port, sender_id, receiver_id, amount, client_id):
        """Send a transaction to a node."""
        try:
            channel = grpc.insecure_channel(f"localhost:{port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)

            transaction = consensus_pb2.Transaction(
                sender_id=str(sender_id),
                receiver_id=str(receiver_id),
                amount=amount
            )

            request = consensus_pb2.RequestMessage(
                client_id=client_id,
                transaction=transaction,
                timestamp=int(time.time() * 1000)
            )

            stub.Request(request)
            channel.close()
            print(f"  ✓ Transaction: {sender_id} -> {receiver_id}: {amount}")
            return True

        except Exception as e:
            print(f"  ✗ Transaction failed: {e}")
            return False

    def disable_node(self, node_id, silent=False):
        """Send DisableNode RPC to a node."""
        port = 8000 + node_id  # Node ID to port mapping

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
        return self.disable_node(node_id, silent=False)

    def recover_node(self, node_id):
        """Send R(ni) command to recover a node."""
        port = 8000 + node_id  # Node ID to port mapping

        try:
            channel = grpc.insecure_channel(f"localhost:{port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)
            stub.EnableNode(consensus_pb2.EnableNodeMessage())
            channel.close()
            print(f"  ✓ Recovered node n{node_id} (port {port})")
            return True

        except Exception as e:
            print(f"  ✗ Recover command failed: {e}")
            return False

    def query_balance(self, account_id):
        """Query and print account balance."""
        print(f"  Query Balance: ", end='')
        print_balance(account_id)

    def execute_command(self, command, client_id_prefix):
        """Execute a single command (transaction, F/R, or balance query)."""

        if command.command_type == 'transaction':
            sender = command.data['sender']
            receiver = command.data['receiver']
            amount = command.data['amount']

            # Determine which node to send to (sender's cluster leader)
            sender_cluster = ClusterConfig.get_cluster_for_account(sender)
            port = ClusterConfig.get_leader_port(sender_cluster)

            client_id = f"{client_id_prefix}_txn_{sender}_{receiver}_{amount}"
            self.send_transaction(port, sender, receiver, amount, client_id)

        elif command.command_type == 'fail':
            node_id = command.data['node_id']
            self.fail_node(node_id)

        elif command.command_type == 'recover':
            node_id = command.data['node_id']
            self.recover_node(node_id)

        elif command.command_type == 'balance_query':
            account_id = command.data['account_id']
            self.query_balance(account_id)

    def initialize_nodes_for_test_set(self, live_nodes):
        """
        Initialize all 9 nodes, then disable nodes not in live_nodes.

        This approach eliminates RPC errors in logs when active nodes try
        to communicate with nodes that don't exist.

        Args:
            live_nodes: List of node IDs (1-9) that should be enabled
        """
        all_node_ids = [1, 2, 3, 4, 5, 6, 7, 8, 9]
        all_ports = [8001, 8002, 8003, 8004, 8005, 8006, 8007, 8008, 8009]

        print(f"\nInitializing all 9 nodes...")
        print(f"Live nodes: {live_nodes}")

        # Start all 9 nodes
        processes = restart_nodes(all_ports)
        if processes:
            self.active_processes.extend(processes)

        # Wait for all nodes to start
        time.sleep(2.0)

        # Disable nodes NOT in live_nodes
        disabled_nodes = [nid for nid in all_node_ids if nid not in live_nodes]
        if disabled_nodes:
            print(f"Disabling nodes: {disabled_nodes}")
            for node_id in disabled_nodes:
                self.disable_node(node_id, silent=True)
            time.sleep(0.5)  # Let disable propagate

        print(f"✓ All nodes initialized (Live: {live_nodes}, Disabled: {disabled_nodes})")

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
        Transactions within a batch can execute in parallel,
        but F/R commands create strict ordering boundaries.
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
        for batch_num, batch in enumerate(batches, 1):
            print(f"--- Batch {batch_num} ({len(batch)} command(s)) ---")

            # Execute all commands in this batch
            for command in batch:
                cmd_count += 1
                print(f"[{cmd_count}/{len(test_set.commands)}] {command}")

                client_id = f"set{test_set.set_number}_cmd{cmd_count}"
                self.execute_command(command, client_id)

                # Small delay between commands
                time.sleep(0.3)

            # Wait for batch to complete before moving to next batch
            # (Especially important for F/R commands)
            time.sleep(1.0)
            print()

        print(f"✓ Test Set {test_set.set_number} completed")

    def prompt_user(self, message):
        """Prompt user for yes/no input."""
        while True:
            response = input(f"\n{message} (y/n/skip): ").strip().lower()
            if response in ['y', 'yes']:
                return 'yes'
            elif response in ['n', 'no']:
                return 'no'
            elif response == 'skip':
                return 'skip'
            else:
                print("Please enter 'y', 'n', or 'skip'")

    def run_interactive(self):
        """Run test sets interactively with user prompting."""
        self.load_tests()

        for i, test_set in enumerate(self.test_sets):
            # Prompt before each set
            response = self.prompt_user(f"Process Test Set {test_set.set_number}?")

            if response == 'skip':
                print(f"Skipping Test Set {test_set.set_number}")
                continue
            elif response == 'no':
                print("Exiting test runner")
                break

            # FLUSH before each set to ensure clean state
            print("\nFLUSHing system state...")
            all_ports = [8001, 8002, 8003, 8004, 8005, 8006, 8007, 8008, 8009]
            processes = full_flush(restart=True, ports=all_ports)
            if processes:
                self.active_processes.extend(processes)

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

            # Offer to query balances/database
            query = self.prompt_user("Query balances/database after this set?")
            if query == 'yes':
                while True:
                    cmd = input("\nEnter command (printBalance <id>, printDB, or done): ").strip()

                    if cmd.lower() == 'done':
                        break
                    elif cmd.lower() == 'printdb':
                        print_db()
                    elif cmd.lower().startswith('printbalance'):
                        parts = cmd.split()
                        if len(parts) == 2:
                            account_id = parts[1]
                            print_balance(account_id)
                        else:
                            print("Usage: printBalance <account_id>")

        print("\n" + "=" * 70)
        print("All test sets completed!")
        print("=" * 70)


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 test_runner.py <csv_file>")
        print("\nExample:")
        print("  python3 test_runner.py /tmp/test_input.csv")
        sys.exit(1)

    csv_file = sys.argv[1]
    runner = TestRunner(csv_file)
    runner.run_interactive()


if __name__ == "__main__":
    main()
