# orchestrator.py
import sys
import subprocess
import time
import signal
import json
from pathlib import Path
import shutil
from datetime import datetime
import grpc
from proto import consensus_pb2
from proto import consensus_pb2_grpc
from utils.input import extract_test_data
from config.cluster_config import ClusterConfig


# Updated for 9 nodes across 3 clusters
SERVER_PORT_MAPPING = {
    "n1": 8001, "n2": 8002, "n3": 8003,  # Cluster 1
    "n4": 8004, "n5": 8005, "n6": 8006,  # Cluster 2
    "n7": 8007, "n8": 8008, "n9": 8009   # Cluster 3
}
ALL_PORTS = list(SERVER_PORT_MAPPING.values())


class StableLeaderPaxosOrchestrator:
    def __init__(self):
        self.server_procs = {}
        self.client_proc = None
        self.client_stub = None
        self.server_log_handles = {}
        self.client_log_handle = None
        self.node_channels = {}
        self.node_stubs = {}

        self.test_sets = extract_test_data("./testcases.csv")
        self.set_sequence = sorted(self.test_sets.keys())
        self.current_set_idx = 0 if self.set_sequence else -1

    def start_servers(self):
        self._clear_node_logs(ALL_PORTS)
        for port in ALL_PORTS:
            data_dir = Path(f"node_data_{port}")
            data_dir.mkdir(parents=True, exist_ok=True)
            log_handle = open(data_dir / "process_output.log", "w")

            # Use new server/node_server.py with automatic cluster detection
            cmd = [sys.executable, "server/node_server.py", "--port", str(port)]

            p = subprocess.Popen(cmd, stdout=log_handle, stderr=subprocess.STDOUT)
            self.server_procs[port] = p
            self.server_log_handles[port] = log_handle

            cluster_id = ClusterConfig.get_cluster_for_port(port)
            print(f"Started server node on port {port} (cluster {cluster_id})")
        time.sleep(3)  # Increased wait time for database connections
        for port in ALL_PORTS:
            self._get_node_stub(port)

    def start_client(self):
        if self.client_proc:
            print("Client already running")
            return
        start_set = (
            self.set_sequence[self.current_set_idx]
            if self.current_set_idx >= 0
            else 1
        )
        cmd = [
            sys.executable,
            "client.py",
            "--csv",
            "./testcases.csv",
            "--set",
            str(start_set),
        ]
        client_log = open("client_process.log", "w")
        self.client_proc = subprocess.Popen(
            cmd, stdout=client_log, stderr=subprocess.STDOUT
        )
        self.client_log_handle = client_log
        time.sleep(1)
        channel = grpc.insecure_channel("localhost:9001")
        self.client_stub = consensus_pb2_grpc.PaxosServiceStub(channel)
        print("Started single client process on port 9001")

    def interactive_menu(self):
        self.start_servers()
        self._apply_live_nodes_for_current_set()
        self.start_client()
        while True:
            # Display current set
            if self.current_set_idx >= 0:
                current_set = self.set_sequence[self.current_set_idx]
                print(f"\n[Current Set: {current_set}]")

            print(
                "\nOptions:\n"
                "  n - Continue to next test set\n"
                "  x - Jump to specific set\n"
                "  l - Print log for a node\n"
                "  d - Print datastore for a node\n"
                "  s - Print status for a sequence number\n"
                "  v - Print NEW-VIEW messages\n"
                "  q - Quit\n"
            )
            choice = input("Enter choice: ").strip().lower()

            if choice == "n":
                if not self._advance_to_next_set():
                    print("No more sets to process.")
                    continue
            elif choice == "x":
                raw_input = input("Enter set number to jump to: ").strip()
                if not raw_input:
                    print("No set number provided.")
                    continue
                try:
                    target_set = int(raw_input)
                    self._jump_to_set(target_set)
                except ValueError:
                    print(f"Invalid set number: {raw_input}")
            elif choice == "l":
                self.print_node_log()
            elif choice == "d":
                self.print_node_datastore()
            elif choice == "s":
                self.print_sequence_status()
            elif choice == "v":
                self.print_new_view_messages()
            elif choice == "q":
                break
            else:
                print("Unrecognized option.")
        self.stop_all()

    def stop_all(self):
        for port, proc in list(self.server_procs.items()):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
            handle = self.server_log_handles.pop(port, None)
            if handle:
                try:
                    handle.close()
                except Exception:
                    pass
        self.server_procs.clear()
        self.server_log_handles.clear()
        if self.client_proc:
            if self.client_proc.poll() is None:
                self.client_proc.terminate()
                try:
                    self.client_proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.client_proc.kill()
            if self.client_log_handle:
                try:
                    self.client_log_handle.close()
                except Exception:
                    pass
                self.client_log_handle = None
            self.client_proc = None

        for channel in self.node_channels.values():
            try:
                channel.close()
            except Exception:
                pass
        self.node_channels.clear()
        self.node_stubs.clear()

    def _clear_node_logs(self, ports):
        """Ensure node log files start empty for each orchestrator run."""
        for port in ports:
            data_dir = Path(f"node_data_{port}")
            try:
                if data_dir.exists():
                    shutil.rmtree(data_dir)
                data_dir.mkdir(parents=True, exist_ok=True)
                # Seed fresh files
                (data_dir / f"paxos_node_{port}.log").write_text("")
                (data_dir / "request_log.json").write_text("[]")
                (data_dir / "paxos_state.json").write_text(json.dumps({}, indent=2))

                # Note: Account balances are now stored in PostgreSQL, not JSON files
                # Database reset is handled separately via storage layer
            except Exception as exc:
                print(f"Warning: could not clear log for node {port}: {exc}")

    def _reset_databases(self):
        """Reset all PostgreSQL databases to initial state."""
        try:
            from storage.db_setup import reset_all_databases
            print("  Resetting PostgreSQL databases...")
            reset_all_databases()
            print("  Database reset complete.")
        except Exception as exc:
            print(f"Warning: could not reset databases: {exc}")

    def _prompt_node_port(self):
        raw = input("Enter node port (e.g., 8001): ").strip()
        if not raw:
            print("No port provided.")
            return None
        try:
            return int(raw)
        except ValueError:
            print(f"Invalid port: {raw}")
            return None

    def print_node_log(self):
        port = self._prompt_node_port()
        if not port:
            return
        log_path = Path(f"node_data_{port}") / "request_log.json"
        if not log_path.exists():
            print(f"No request log found for node {port}.")
            return
        try:
            entries = json.loads(log_path.read_text())
        except Exception as exc:
            print(f"Could not read log for node {port}: {exc}")
            return
        if not entries:
            print(f"No entries recorded for node {port}.")
            return
        print(f"\nRequest log for node {port}:")
        for idx, entry in enumerate(entries, 1):
            event = entry.get("event", "UNKNOWN")
            ts = entry.get("timestamp", "-")
            seq = entry.get("sequence_number")
            client = entry.get("client_id", "-")
            txn = entry.get("transaction", {})
            txn_desc = (
                f"{txn.get('sender')} -> {txn.get('receiver')} : {txn.get('amount')}"
                if txn else "-"
            )
            extra_keys = {"event", "timestamp", "sequence_number", "client_id", "transaction"}
            extras = {k: v for k, v in entry.items() if k not in extra_keys}
            extra_str = ", ".join(f"{k}={v}" for k, v in extras.items()) if extras else ""
            line = f"{idx}. [{ts}] event={event}"
            if seq is not None:
                line += f", seq={seq}"
            line += f", client={client}, txn={txn_desc}"
            if extra_str:
                line += f" ({extra_str})"
            print(line)

    def print_node_datastore(self):
        port = self._prompt_node_port()
        if not port:
            return

        # Query PostgreSQL database instead of JSON file
        try:
            cluster_id = ClusterConfig.get_cluster_for_port(port)
            numeric_node_id = ClusterConfig.PORT_TO_NODE[port]
            db_name = ClusterConfig.get_database_name(numeric_node_id)

            from storage.postgres_store import PostgreSQLStateStore

            db_config = {
                'host': 'localhost',
                'port': 5432,
                'database': db_name,
                'user': 'postgres',
                'password': 'postgres'
            }

            store = PostgreSQLStateStore(db_config)

            # Get all account balances (sample approach)
            # For testing, we'll query specific test accounts
            print(f"\nAccount balances for node {port} (database: {db_name}):")

            # Query test accounts (A-J for legacy compatibility, plus numeric accounts 1-9000)
            test_accounts = ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J"]
            for account in test_accounts:
                try:
                    balance = store.get_balance(account)
                    if balance is not None:
                        print(f"  {account}: {balance}")
                except Exception:
                    pass

            # Query numeric accounts in this cluster's range
            account_range = ClusterConfig.get_account_range(cluster_id)
            if account_range:
                start, end = account_range
                print(f"\n  Accounts {start}-{end} (cluster {cluster_id} range):")
                # Sample first 10 accounts in range
                for account_id in range(start, min(start + 10, end + 1)):
                    try:
                        balance = store.get_balance(str(account_id))
                        if balance is not None:
                            print(f"    {account_id}: {balance}")
                    except Exception:
                        pass

            store.close()

        except Exception as exc:
            print(f"Could not read datastore for node {port}: {exc}")

    def _prompt_sequence_number(self):
        raw = input("Enter sequence number: ").strip()
        if not raw:
            print("No sequence provided.")
            return None
        try:
            seq = int(raw)
            if seq <= 0:
                raise ValueError
            return seq
        except ValueError:
            print(f"Invalid sequence number: {raw}")
            return None

    def _sequence_status_from_file(self, port, sequence_number):
        log_path = Path(f"node_data_{port}") / "request_log.json"
        if not log_path.exists():
            return None
        try:
            entries = json.loads(log_path.read_text())
        except Exception:
            return None

        executed = False
        committed = False
        accepted = False

        for entry in entries:
            if entry.get("sequence_number") != sequence_number:
                continue
            event = entry.get("event", "")
            if event == "EXECUTED_IN_ORDER":
                executed = True
            elif event in {"COMMIT_RECORDED", "NOOP_COMMIT_RECORDED"}:
                committed = True
            elif event in {"ACCEPTED_PROPOSAL", "NOOP_ACCEPTED"}:
                accepted = True

        if executed:
            return "E"
        if committed:
            return "C"
        if accepted:
            return "A"
        return "X"

    def print_sequence_status(self):
        seq = self._prompt_sequence_number()
        if seq is None:
            return
        print(
            "\nSequence status (A=Accepted, C=Committed, E=Executed, X=No status):"
        )
        for node, port in SERVER_PORT_MAPPING.items():
            status = self._sequence_status_from_file(port, seq)
            status = status if status is not None else "?"
            print(f"  {node} ({port}): {status}")

    def print_new_view_messages(self):
        records = []
        for node, port in SERVER_PORT_MAPPING.items():
            log_path = Path(f"node_data_{port}") / "request_log.json"
            if not log_path.exists():
                continue
            try:
                entries = json.loads(log_path.read_text())
            except Exception:
                continue
            for entry in entries:
                if entry.get("event") not in {"NEW_VIEW_SENT", "NEW_VIEW_RECEIVED"}:
                    continue
                ts_str = entry.get("timestamp") or "-"
                try:
                    ts_key = datetime.fromisoformat(ts_str)
                except Exception:
                    ts_key = None
                records.append((ts_key, ts_str, node, port, entry))

        if not records:
            print("\nNo NEW-VIEW messages recorded.")
            return

        records.sort(key=lambda item: (item[0] or datetime.min, item[1]))

        print("\nNEW-VIEW messages:")
        for idx, (_, ts, node, port, entry) in enumerate(records, 1):
            event = entry.get("event")
            extra = entry.get("extra")
            ballot_term = extra.get("ballot_term")
            ballot_node = extra.get("ballot_node")
            accepted = extra.get("accepted_messages", [])
            raw_payload = extra.get("raw_payload")
            print(
                f"{idx}. [{ts}] node={node} ({port}) event={event}"
                f" ballot=({ballot_term}, {ballot_node})"
            )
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
            elif accepted:
                # Fallback: display summary format (for older logs)
                for msg in accepted:
                    seq = msg.get("sequence_number")
                    client_id = msg.get("client_id")
                    sender = msg.get("sender")
                    receiver = msg.get("receiver")
                    amount = msg.get("amount")
                    acc_term = msg.get("accept_ballot_term")
                    acc_node = msg.get("accept_ballot_node")
                    print(
                        f"    seq={seq}, ballot=({acc_term}, {acc_node}), "
                        f"client={client_id}, txn={sender}->{receiver}:{amount}"
                    )
            else:
                print("    (no accepted messages)")

    def _get_node_stub(self, port):
        if port in self.node_stubs:
            return self.node_stubs[port]
        try:
            channel = grpc.insecure_channel(f"localhost:{port}")
            stub = consensus_pb2_grpc.PaxosServiceStub(channel)
            self.node_channels[port] = channel
            self.node_stubs[port] = stub
            return stub
        except Exception:
            return None

    def _set_node_enabled(self, port, enabled):
        stub = self._get_node_stub(port)
        if not stub:
            return
        try:
            if enabled:
                stub.EnableNode(consensus_pb2.EnableNodeMessage())
            else:
                stub.DisableNode(consensus_pb2.DisableNodeMessage())
        except Exception as exc:
            action = "enable" if enabled else "disable"
            print(f"Warning: failed to {action} node {port}: {exc}")

    def _reset_system_state(self):
        """Completely reset all system state for fresh set execution."""
        print("Resetting system state...")

        # 1. Stop client if running
        if self.client_proc:
            print("  Stopping client...")
            if self.client_proc.poll() is None:
                self.client_proc.terminate()
                try:
                    self.client_proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.client_proc.kill()
            if self.client_log_handle:
                try:
                    self.client_log_handle.close()
                except Exception:
                    pass
                self.client_log_handle = None
            self.client_proc = None
            self.client_stub = None
            time.sleep(0.5)

        # 2. Clear all node state (logs, checkpoints, balances, paxos state)
        print("  Clearing all node state files...")
        self._clear_node_logs(ALL_PORTS)

        # 3. Reset PostgreSQL databases to initial state
        self._reset_databases()

        # 4. Enable all nodes (reset to baseline)
        print("  Enabling all nodes...")
        for port in ALL_PORTS:
            self._set_node_enabled(port, True)
        time.sleep(0.5)

        print("System state reset complete.")

    def _apply_live_nodes_for_current_set(self):
        if self.current_set_idx < 0 or self.current_set_idx >= len(self.set_sequence):
            return
        set_num = self.set_sequence[self.current_set_idx]
        metadata = self.test_sets.get(set_num, {})
        live_nodes = metadata.get("live_nodes", [])
        live_ports = {
            SERVER_PORT_MAPPING[node]
            for node in live_nodes
            if node in SERVER_PORT_MAPPING
        }
        for port in ALL_PORTS:
            self._set_node_enabled(port, port in live_ports)

    def _advance_to_next_set(self):
        if self.current_set_idx < 0:
            return False
        if self.current_set_idx + 1 >= len(self.set_sequence):
            return False

        # Reset system state before advancing
        self._reset_system_state()

        # Advance to next set
        self.current_set_idx += 1
        set_num = self.set_sequence[self.current_set_idx]
        print(f"\nAdvanced to Set {set_num}")

        # Apply live nodes configuration for new set
        self._apply_live_nodes_for_current_set()

        # Restart client for new set
        self.start_client()

        return True

    def _jump_to_set(self, target_set_num):
        """Jump to a specific set number, resetting all state."""
        # Validate set number
        if target_set_num not in self.test_sets:
            print(f"Error: Set {target_set_num} does not exist.")
            print(f"Available sets: {sorted(self.test_sets.keys())}")
            return False

        # Find the index of the target set
        try:
            target_idx = self.set_sequence.index(target_set_num)
        except ValueError:
            print(f"Error: Set {target_set_num} not found in sequence.")
            return False

        # Reset system state
        self._reset_system_state()

        # Jump to target set
        self.current_set_idx = target_idx
        print(f"\nJumped to Set {target_set_num}")

        # Apply live nodes configuration for target set
        self._apply_live_nodes_for_current_set()

        # Restart client for target set
        self.start_client()

        return True


if __name__ == "__main__":
    orch = StableLeaderPaxosOrchestrator()
    signal.signal(signal.SIGINT, lambda s, f: orch.stop_all() or sys.exit(0))
    orch.interactive_menu()
