from queue import Queue
import random
import sys
import grpc
from concurrent import futures
import threading
import time
import json
import os
import argparse
from datetime import datetime
from collections import defaultdict

# Import generated gRPC code
try:
    from proto import consensus_pb2
    from proto import consensus_pb2_grpc
except ImportError:
    print("Error: gRPC generated files not found.")
    print(
        "Please run: python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. ./paxos.proto"
    )
    sys.exit(1)

NOOP_CLIENT_ID = "__NOOP__"
NOOP_SENDER_ID = "__NOOP_SENDER__"
NOOP_RECEIVER_ID = "__NOOP_RECEIVER__"

class PaxosNodeData:

    def __init__(self, node_id, port, checkpoint_period=10, enable_log_trimming=False):
        self.node_id = node_id
        self.port = port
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
        self.accepted_proposals = {}  # seq_num -> (ballot, request)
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

        # Client state management
        self.client_connections = {}  # client_id -> grpc_stub

        # Node connections
        self.peer_nodes = {}  # port -> grpc_stub
        self.other_node_ports = []

        # Transaction state
        self.account_balances = defaultdict(
            int
        )  # Initialize all accounts with 0 balance
        self.processed_transactions = {}  # txn_key -> cached result

        # Track requests awaiting leader discovery to avoid log spam
        self.pending_no_leader_requests = set()
        self.set_number_factor = 1_000_000

        # Failure state (LF-induced)
        self.is_failed = False

        # Leader election tracking
        self.deferred_prepare = None  # Highest PREPARE seen while timer active
        self.last_prepare_received = 0  # Timestamp of last PREPARE receipt

        # Create node-specific data directory
        self.data_dir = f"node_data_{port}"
        os.makedirs(self.data_dir, exist_ok=True)

        # Node-specific files
        self.log_file = os.path.join(self.data_dir, f"paxos_node_{port}.log")
        self.state_file = os.path.join(self.data_dir, "paxos_state.json")
        self.balances_file = os.path.join(self.data_dir, "account_balances.json")
        self.request_log_file = os.path.join(self.data_dir, "request_log.json")
        self.checkpoint_file = os.path.join(self.data_dir, "checkpoint.json")
        self.request_log = []
        if os.path.exists(self.request_log_file):
            try:
                with open(self.request_log_file, "r") as f:
                    self.request_log = json.load(f)
            except Exception:
                self.request_log = []

        # Initialize with some balance for demo purposes
        self.account_balances.update(
            {
                "A": 10,
                "B": 10,
                "C": 10,
                "D": 10,
                "E": 10,
                "F": 10,
                "G": 10,
                "H": 10,
                "I": 10,
                "J": 10,
            }
        )

        self.start_time = time.time()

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

    def save_balances(self):
        try:
            balances_dict = dict(self.account_balances)
            with open(self.balances_file, "w") as f:
                json.dump(balances_dict, f, indent=2)
        except Exception as e:
            self.log(f"Error saving balances: {e}")

    def load_balances(self):
        try:
            if os.path.exists(self.balances_file):
                with open(self.balances_file, "r") as f:
                    balances = json.load(f)
                    self.account_balances.update(balances)
                    self.log(f"Loaded balances for {len(balances)} accounts")
        except Exception as e:
            self.log(f"Error loading balances: {e}")

    def load_checkpoint(self):
        """Load checkpoint from disk if it exists"""
        try:
            if os.path.exists(self.checkpoint_file):
                with open(self.checkpoint_file, "r") as f:
                    checkpoint_data = json.load(f)
                    self.latest_checkpoint_seq = checkpoint_data.get("sequence_number", 0)
                    self.log(f"Loaded checkpoint at seq={self.latest_checkpoint_seq}")
        except Exception as e:
            self.log(f"Error loading checkpoint: {e}")

    def can_execute_transaction(self, transaction):
        sender_balance = self.account_balances[transaction.sender_id]
        return sender_balance >= transaction.amount

    def execute_transaction(self, transaction):
        if self.can_execute_transaction(transaction):
            self.account_balances[transaction.sender_id] -= transaction.amount
            self.account_balances[transaction.receiver_id] += transaction.amount
            self.save_balances()
            return "success"
        else:
            return "failure"

    def _reset_leader_timer(self):
        self.last_leader_msg = time.time()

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
        if timestamp is None:
            return None
        return timestamp // self.set_number_factor

    def format_request_context(self, request):
        set_num = self.extract_set_number(request)
        txn = getattr(request, "transaction", None)
        if txn is not None:
            return (
                f"set={set_num}, txn={txn.sender_id}->{txn.receiver_id}:{txn.amount}"
            )
        return f"set={set_num}"

    def record_request_event(
        self, event_type, request=None, sequence_number=None, extra=None
    ):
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
                json.dump(self.request_log, f, indent=2)
        except Exception as exc:
            self.log(f"Error writing request log: {exc}")


class PaxosServiceImplementation(consensus_pb2_grpc.PaxosServiceServicer):
    def __init__(self, node_data, paxos_node):
        self.data = node_data
        self.node = paxos_node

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

            self.data.client_request_queue.put(request)
            self.data._reset_leader_timer()
            self.node.record_request_event("REQUEST_QUEUED", request)
            ctx = self.data.format_request_context(request)
            self.data.log(
                f"Queued client request: {request.client_id} -> {request.transaction} ({ctx})"
            )
            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling request: {e}")
            return consensus_pb2.Empty()

    def Response(self, request, context):
        try:
            result = request.result
            self.data.log(
                f"Received response for client {result.client_id}: {result.verdict}"
            )
            # In a real implementation, process the response
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling response: {e}")
            return consensus_pb2.Empty()

    def Prepare(self, request, context):
        try:
            incoming = request.ballot_number
            now = time.time()
            self.data.last_prepare_received = now
            self.data.log(
                f"Received PREPARE from term {incoming.term_id}, node {incoming.node_id}"
            )

            if not self.data.is_enabled:
                self.data.log("Node disabled; ignoring PREPARE")
                return consensus_pb2.Empty()

            # Ignore if ballot is not higher than any seen/promised
            if self.data.promised_ballot and not self.node._is_higher_ballot(
                incoming, self.data.promised_ballot
            ):
                return consensus_pb2.Empty()

            if self.node._leader_timer_expired():
                # Timer expired: accept this prepare if ballot higher
                self.node._promise_ballot(incoming)
                self.data.deferred_prepare = None
            else:
                # Timer still active: remember highest prepare to respond later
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
            ballot = request.ballot_number
            term = (ballot.term_id, ballot.node_id)

            # Backup now identifies itself explicitly via PromiseMessage.backup_node_id
            sender_id = getattr(request, "backup_node_id", 0)
            if not sender_id:
                sender_id = ballot.node_id

            if not self.data.is_enabled:
                self.data.log("Node disabled; ignoring PROMISE handling")
                return consensus_pb2.Empty()
            if self.node.is_failed():
                self.data.log("Node in fail-stop mode; ignoring PROMISE handling")
                return consensus_pb2.Empty()

            # 1) Record the promise and collect accept_tuples and checkpoint_sequence
            promise_data = self.data.promises_received[term]
            if not promise_data["nodes"]:
                promise_data["nodes"].add(self.data.port)  # proposer counts itself
            if sender_id:
                try:
                    sender_port = int(sender_id)
                    promise_data["nodes"].add(sender_port)
                except (TypeError, ValueError):
                    self.data.log(
                        f"Warning: could not parse promise sender id '{sender_id}'"
                    )
            promise_data["accept_tuples"].extend(request.accept_tuples)

            # Collect checkpoint sequence from this promise
            checkpoint_seq = getattr(request, "checkpoint_sequence", 0)
            promise_data["checkpoint_sequences"].append(checkpoint_seq)

            count = len(promise_data["nodes"])
            self.data.log(f"Promise from {sender_id} for term {term}: count={count}, checkpoint_seq={checkpoint_seq}")

            # If we're the leader and this is for our ballot, process it
            if count >= 3:
                self.node._send_new_view(term, promise_data["accept_tuples"], promise_data["checkpoint_sequences"])
                # Clear to avoid re-sending
                self.data.promises_received.pop(term, None)

            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling promise: {e}")
            return consensus_pb2.Empty()

    def Accept(self, request, context):
        try:
            ballot = request.ballot_number
            seq_num = request.sequence_number
            req = request.message

            self.node._update_current_set_number(req)

            if self.node.is_failed():
                self.data.log("Node in fail-stop mode; not responding to ACCEPT")
                return consensus_pb2.Empty()

            self.data.log(
                f"Received ACCEPT for seq {seq_num}, ballot term {ballot.term_id} ({self.data.format_request_context(req)})"
            )

            if not self.data.is_enabled:
                self.data.log("Node disabled; not responding to ACCEPT")
                return consensus_pb2.Empty()

            # Check if we can accept
            if (
                self.data.promised_ballot is None
                or self.node._is_higher_ballot(ballot, self.data.promised_ballot)
                or self.node._is_same_ballot(ballot, self.data.promised_ballot)
            ):
                # Accept the proposal
                self.data.accepted_proposals[seq_num] = (ballot, req)

                # Reset leader timeout timer
                self.data._reset_leader_timer()

                self.node.record_request_event(
                    "ACCEPTED_PROPOSAL",
                    req,
                    sequence_number=seq_num,
                    extra={"ballot_term": ballot.term_id},
                )
                # Send Accepted back to leader
                self._send_accepted_to_leader(ballot, seq_num, req)

            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling accept: {e}")
        return consensus_pb2.Empty()

    def NewView(self, request, context):
        ballot = request.ballot_number
        accept_log = request.accepted_messages

        for msg in accept_log:
            self.node._update_current_set_number(msg.message)

        accepted_summary = []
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

        # Extract checkpoint_sequence from NEW-VIEW
        new_view_checkpoint_seq = getattr(request, "checkpoint_sequence", 0)

        self.node.record_request_event(
            "NEW_VIEW_RECEIVED",
            extra={
                "ballot_term": ballot.term_id,
                "ballot_node": ballot.node_id,
                "accepted_messages": accepted_summary,
                "checkpoint_sequence": new_view_checkpoint_seq,
            },
        )

        # 1) Validate ballot
        if (
            self.data.promised_ballot
            and not (
                self.node._is_higher_ballot(ballot, self.data.promised_ballot)
                or self.node._is_same_ballot(ballot, self.data.promised_ballot)
            )
        ):
            return consensus_pb2.Empty()

        # 2) Update state
        self.data.promised_ballot = ballot
        self.data._reset_leader_timer()
        self.data.known_leader_port = ballot.node_id

        # 3) Step down if another node is the leader
        if self.data.is_leader and ballot.node_id != self.data.port:
            self.data.is_leader = False
            self.data.log(f"Stepping down: received NEW-VIEW from leader {ballot.node_id}")

        if not self.data.is_enabled:
            self.data.log("Node disabled; ignoring NEW-VIEW actions")
            return consensus_pb2.Empty()
        if self.node.is_failed():
            self.data.log("Node in fail-stop mode; ignoring NEW-VIEW actions")
            return consensus_pb2.Empty()

        # Request checkpoint if NEW-VIEW indicates a newer one
        if new_view_checkpoint_seq > self.data.latest_checkpoint_seq:
            self.data.log(
                f"NEW-VIEW indicates checkpoint at seq={new_view_checkpoint_seq}, "
                f"my checkpoint at seq={self.data.latest_checkpoint_seq}, requesting..."
            )
            self.node._request_checkpoint_from_leader(ballot.node_id)

        # 3) Accept each entry and send individual ACCEPTED messages
        for accepted_msg in accept_log:
            seq = accepted_msg.sequence_number
            self.data.accepted_proposals[seq] = (ballot, accepted_msg.message)
            self.data.log(f"Accepted seq={seq} from NEW-VIEW")

            if self.node._is_noop_request(accepted_msg.message):
                self.node.record_request_event(
                    "NOOP_ACCEPTED",
                    accepted_msg.message,
                    sequence_number=seq,
                    extra={"ballot_term": ballot.term_id},
                )

            # Send individual ACCEPTED message for this sequence
            accepted_msg = consensus_pb2.AcceptedMessage(
                ballot_number=ballot,
                sequence_number=seq,
                message=accepted_msg.message,
                backup_node_id=self.data.port,
            )

            # Send to leader
            if ballot.node_id in self.node.peer_stubs:
                self.node.peer_stubs[ballot.node_id].Accepted(accepted_msg)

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

            # Only apply if newer than current checkpoint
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
                # Return empty checkpoint
                return consensus_pb2.CheckpointMessage(sequence_number=0)
        except Exception as exc:
            self.data.log(f"Error handling checkpoint request: {exc}")
            return consensus_pb2.CheckpointMessage(sequence_number=0)

    def Accepted(self, request, context):
        try:
            ballot = request.ballot_number
            seq = request.sequence_number
            sender = request.backup_node_id

            self.node._update_current_set_number(request.message)

            if not self.data.is_enabled:
                self.data.log("Node disabled; ignoring ACCEPTED message")
                return consensus_pb2.Empty()
            if self.node.is_failed():
                self.data.log("Node in fail-stop mode; ignoring ACCEPTED message")
                return consensus_pb2.Empty()

            # Simple key: just sequence number
            if seq not in self.data.accepts_received:
                self.data.accepts_received[seq] = {
                    "ballot": ballot,
                    "nodes": set(),
                    "message": request.message,
                }

            current_data = self.data.accepts_received[seq]
            if self.node._is_same_ballot(ballot, current_data["ballot"]):
                current_data["nodes"].add(sender)
                count = len(current_data["nodes"]) + 1  # includes the leader itself as well

                self.data.log(f"ACCEPTED from {sender} for seq={seq}: count={count}")

                # On majority, commit this sequence
                if count >= 3:
                    self._commit_sequence(seq, current_data["message"], ballot)
                    self.data.accepts_received.pop(seq, None)  # Clear after commit

            elif self.node._is_higher_ballot(ballot, current_data["ballot"]):
                # New leader with higher ballot - reset tracking
                self.data.accepts_received[seq] = {
                    "ballot": ballot,
                    "nodes": {sender},
                    "message": request.message,
                }
                self.data.log(f"New ballot for seq={seq}, reset tracking")

            # Ignore lower/stale ballots
            return consensus_pb2.Empty()

        except Exception as e:
            self.data.log(f"Error handling accepted: {e}")
            return consensus_pb2.Empty()

    def Commit(self, request, context):
        try:
            seq_num = request.sequence_number
            req = request.message

            self.node._update_current_set_number(req)

            if self.node.is_failed():
                self.data.log("Node in fail-stop mode; ignoring COMMIT message")
                return consensus_pb2.Empty()

            self.data.log(
                f"Received COMMIT for seq {seq_num} ({self.data.format_request_context(req)})"
            )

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

            # Record the commit for later execution
            self.data.committed_log[seq_num] = req
            self.data._reset_leader_timer()
            self.data.log(f"Stored committed seq={seq_num}; checking execution order")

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
            if self.node.is_failed():
                return consensus_pb2.Empty()

            # If this node is currently leader, step down (split-brain prevention)
            if self.data.is_leader:
                self.data.log("Received heartbeat while leader - stepping down to prevent split-brain")
                self.node._become_backup(None)  # Step down, leader unknown from heartbeat alone

            self.data._reset_leader_timer()
            self.data.log("Received heartbeat; timer reset")
            return consensus_pb2.Empty()
        except Exception as e:
            self.data.log(f"Error handling heartbeat: {e}")
            return consensus_pb2.Empty()

    def _send_promise_to_node(self, node_id, ballot):
        # In a real implementation, send promise with accepted values
        self.data.log(f"Sending PROMISE to node {node_id}")

    def _send_accepted_to_leader(self, ballot, seq_num, request):
        try:
            accepted_msg = consensus_pb2.AcceptedMessage(
                ballot_number=ballot,
                sequence_number=seq_num,
                message=request,
                backup_node_id=self.data.port,
            )

            # Find leader and send
            leader_port = ballot.node_id  # Assuming leader is proposer
            stub = self.node.peer_stubs.get(leader_port)
            if stub is None:
                try:
                    channel = grpc.insecure_channel(f"localhost:{leader_port}")
                    stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                    self.node.peer_stubs[leader_port] = stub
                    self.data.log(f"Recreated stub to leader {leader_port}")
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

    def _handle_accepted_as_leader(self, ballot, seq_num, request):
        self.data.log(f"Processing ACCEPTED for seq {seq_num}")

    def _send_response_to_client(
        self, request, ballot, verdict, sequence_number=None, note=None
    ):
        result = consensus_pb2.Result(
            request=request,
            ballot_number=ballot,
            client_id=request.client_id,
            verdict=verdict,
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
            self.data.log(
                f"Failed to send response to client {request.client_id}{seq_info}: {exc}"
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

    def _start_leader_election(self):
        self.data.log("Starting leader election")

    def _commit_sequence(self, seq, message, ballot):
        if seq in self.data.committed_log:
            self.data.log(f"Seq {seq} already committed; skipping recommit")
            return
        # Store in committed log
        self.data.committed_log[seq] = message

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

        # Broadcast COMMIT to all nodes
        commit_msg = consensus_pb2.CommitMessage(
            ballot_number=ballot,
            sequence_number=seq,
            message=message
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

    def __init__(self, node_id, port, other_node_ports, leader_port=None,
                 checkpoint_period=10, enable_log_trimming=False):
        self.data = PaxosNodeData(node_id, port, checkpoint_period=checkpoint_period,
                                  enable_log_trimming=enable_log_trimming)
        self.data.other_node_ports = other_node_ports
        self.server = None
        self.service_impl = PaxosServiceImplementation(self.data, self)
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

        # Setup Neightbour node stubs
        self.peer_stubs = {}
        for peer_port in other_node_ports:
            try:
                channel = grpc.insecure_channel(f"localhost:{peer_port}")
                stub = consensus_pb2_grpc.PaxosServiceStub(channel)
                self.peer_stubs[peer_port] = stub
            except Exception as e:
                self.data.log(f"Failed to connect to peer {peer_port}: {e}")

    # ------------------------------------------------------------------
    # No-op helpers
    # ------------------------------------------------------------------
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

    def _generate_and_broadcast_checkpoint(self):
        """Leader generates and broadcasts checkpoint"""
        seq_num = self.data.last_executed_sequence

        # Create checkpoint message
        checkpoint_msg = consensus_pb2.CheckpointMessage(
            sequence_number=seq_num,
            account_balances=dict(self.data.account_balances),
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

    def _save_checkpoint(self, checkpoint_msg):
        """Persist checkpoint to disk and save to history"""
        seq_num = checkpoint_msg.sequence_number
        checkpoint_data = {
            "sequence_number": seq_num,
            "ballot_number": {
                "term_id": checkpoint_msg.ballot_number.term_id,
                "node_id": checkpoint_msg.ballot_number.node_id
            },
            "account_balances": dict(checkpoint_msg.account_balances),
            "timestamp": time.time()
        }

        try:
            # Save latest checkpoint (for recovery)
            with open(self.data.checkpoint_file, 'w') as f:
                json.dump(checkpoint_data, f, indent=2)

            # Save to checkpoint history (for debugging/testing)
            history_dir = os.path.join(self.data.data_dir, "checkpoint_history")
            os.makedirs(history_dir, exist_ok=True)
            history_file = os.path.join(history_dir, f"checkpoint_seq_{seq_num}.json")
            with open(history_file, 'w') as f:
                json.dump(checkpoint_data, f, indent=2)

            self.data.log(f"Checkpoint saved to {self.data.checkpoint_file} and {history_file}")
        except Exception as e:
            self.data.log(f"Error saving checkpoint: {e}")

    def _apply_checkpoint(self, checkpoint_msg):
        """Apply received checkpoint - updates state but KEEPS old logs"""
        seq_num = checkpoint_msg.sequence_number

        # Update checkpoint state
        self.data.latest_checkpoint = checkpoint_msg
        self.data.latest_checkpoint_seq = seq_num

        # Update account balances from checkpoint
        self.data.account_balances = defaultdict(int, checkpoint_msg.account_balances)

        # Save checkpoint history for debugging
        self.data.checkpoint_history.append({
            'sequence_number': seq_num,
            'ballot': f"({checkpoint_msg.ballot_number.term_id}, {checkpoint_msg.ballot_number.node_id})",
            'timestamp': time.time(),
            'balances': dict(checkpoint_msg.account_balances)
        })

        # Persist checkpoint to disk
        self._save_checkpoint(checkpoint_msg)

        # NOTE: We do NOT trim old logs - kept for debugging/testing
        # If trimming enabled, would call: self._trim_logs_up_to(seq_num)

        self.data.log(
            f"CHECKPOINT_APPLIED seq={seq_num}, balances={dict(checkpoint_msg.account_balances)}"
        )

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
        self.data.load_balances()
        self.data.load_checkpoint()
        self.data.log(
            f"Node initialized with {len(self.data.account_balances)} accounts, "
            f"checkpoint at seq={self.data.latest_checkpoint_seq}"
        )

    def record_request_event(self, event_type, request=None, sequence_number=None, extra=None):
        self.data.record_request_event(
            event_type, request=request, sequence_number=sequence_number, extra=extra
        )

    def _apply_commits_in_order(self):
        if not self.data.is_enabled or self.data.is_failed:
            return

        # Retry execution after catch-up (max 2 iterations: normal + after catchup)
        for retry in range(2):
            needs_catchup = False

            with self._commit_lock:
                max_committed_seq = max(self.data.committed_log.keys(), default=0)
                while True:
                    next_seq = self.data.last_executed_sequence + 1
                    entry = self.data.committed_log.get(next_seq)
                    if entry is None:
                        if next_seq <= max_committed_seq:
                            # Backfill missing slot with a no-op placeholder
                            noop_request = self._make_noop_request(next_seq)
                            self.data.committed_log[next_seq] = noop_request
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
                            # Don't execute the NOOP yet - break and let catch-up run first
                            break
                        else:
                            break

                    request = entry.get("request") if isinstance(entry, dict) else entry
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
                            verdict = self.data.execute_transaction(request.transaction)
                        if txn_key:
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
                # After catch-up, continue loop to retry execution
            else:
                # No catch-up needed, exit retry loop
                break

    def _synchronize_next_sequence(self):
        max_committed = max(self.data.committed_log.keys(), default=0)
        max_accepted = max(self.data.accepted_proposals.keys(), default=0)
        self.data.next_sequence_number = max(
            self.data.next_sequence_number, max_committed + 1, max_accepted + 1
        )

    def get_client_stub(self):
        if self._client_stub is not None:
            return self._client_stub
        try:
            self._client_channel = grpc.insecure_channel("localhost:9001")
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

    def start_server(self):
        try:
            self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=20))
            consensus_pb2_grpc.add_PaxosServiceServicer_to_server(
                self.service_impl, self.server
            )

            listen_addr = f"localhost:{self.data.port}"
            self.server.add_insecure_port(listen_addr)
            self.server.start()

            self.data.log(f"Paxos node started on port {self.data.port}")

            self._request_worker = threading.Thread(
                target=self._process_queued_requests, daemon=True
            )
            self._request_worker.start()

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
            self.data.save_balances()
            self.server.stop(grace=5)
        self.close_client_stub()

    def _background_tasks(self):
        while self.data.is_active:
            try:
                self.data.log(
                    f"Status: Leader={self.data.is_leader}, "
                    f"Committed={len(self.data.committed_log)}, "
                    f"Accounts={len(self.data.account_balances)}"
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

    def _leader_heartbeat(self):
        while self.data.is_active and self.data.is_leader:
            try:
                if self.data.is_failed:
                    time.sleep(0.1)
                    continue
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

    def _ensure_heartbeat_thread(self):
        if self._heartbeat_thread is None or not self._heartbeat_thread.is_alive():
            self._heartbeat_thread = threading.Thread(
                target=self._leader_heartbeat, daemon=True
            )
            self._heartbeat_thread.start()

    def _election_timer(self):
        while self.data.is_active:
            if not self.data.is_enabled:
                time.sleep(0.1)
                continue
            if self.data.is_failed:
                time.sleep(0.1)
                continue
            now = time.time()
            elapsed = (now - self.data.last_leader_msg) * 1000
            if elapsed >= self.data.leader_timeout:
                # leader timeout expired
                processed = False
                if self.data.deferred_prepare:
                    self._process_deferred_prepare()
                    processed = True

                time_since_own_prepare = now - self.data.last_prepare_time
                time_since_other_prepare = now - self.data.last_prepare_received

                can_send = time_since_own_prepare > self.data.election_cooldown
                recent_foreign_prepare = time_since_other_prepare <= self.data.election_cooldown

                if can_send and not processed and not recent_foreign_prepare:
                    self._start_prepare()  # send PREPARE(ballot)
            time.sleep(0.01)  # check every 10ms

    def _start_prepare(self):
        if not self.data.is_enabled or self.data.is_failed:
            return
        self.data.last_prepare_time = time.time()
        # increment term
        b = self.data.current_ballot
        b.term_id += 1
        b.node_id = self.data.port
        self.data.current_ballot = b
        # broadcast PREPARE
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
            for seq_num, (ballot, request) in promise_tuples.items():
                accept_tuples.append(
                    consensus_pb2.AcceptTuple(
                        accept_num=ballot, accept_seq=seq_num, accept_val=request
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

    def _process_queued_requests(self):
        while self.data.is_active:
            try:
                request = self.data.client_request_queue.get(timeout=1)

                if not self.data.is_enabled:
                    self.data.log("Node disabled; dropping queued client request")
                    self.node.record_request_event("DROPPED_DISABLED", request)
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

                if self.data.is_leader:
                    self._handle_request_as_leader(request)
                else:
                    self._forward_request_to_leader(request)

                self.data.client_request_queue.task_done()
            except Exception as e:
                continue

    def _handle_request_as_leader(self, request):
        if not self.data.is_enabled:
            self.data.log("Node disabled; cannot handle leader request")
            return
        if self.data.is_failed:
            self.data.log("Node in fail-stop mode; cannot handle leader request")
            return
        txn_key = self.data.build_transaction_key(request)
        if txn_key and txn_key in self.data.processed_transactions:
            cached = self.data.processed_transactions[txn_key]
            self.data.record_request_event(
                "LEADER_DUPLICATE_DROPPED",
                request,
                extra={"verdict": cached.get("verdict")},
            )
            self.service_impl._respond_with_cached_result(request, cached)
            return

        self.data._reset_leader_timer()
        if txn_key:
            self.data.pending_no_leader_requests.discard(txn_key)

        seq_num = self.data.next_sequence_number
        self.data.next_sequence_number += 1

        self.data.accepted_proposals[seq_num] = (self.data.current_ballot, request)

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
        accept_msg = consensus_pb2.AcceptMessage(
            ballot_number=self.data.current_ballot,
            sequence_number=seq_num,
            message=request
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
            self.node.record_request_event("FORWARD_SKIPPED_DISABLED", request)
            return
        if (
            self.data.known_leader_port
            and self.data.known_leader_port in self.peer_stubs
        ):
            try:
                stub = self.peer_stubs[self.data.known_leader_port]
                stub.Request(request)  # Forward to leader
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

        # Process any queued requests immediately
        self._process_pending_requests_as_new_leader()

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

    def _process_pending_requests_as_new_leader(self):
        pending_count = self.data.client_request_queue.qsize()
        self.data.log(f"Processing {pending_count} pending requests as new leader")

        # Note: The worker thread will naturally process these
        # as it continues to pull from the queue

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

        # Calculate max checkpoint sequence from promise quorum
        max_checkpoint_seq = max(checkpoint_sequences) if checkpoint_sequences else 0

        new_view_msg = consensus_pb2.NewViewMessage(
            ballot_number=ballot,
            accepted_messages=accept_log,
            checkpoint_sequence=max_checkpoint_seq
        )

        accepted_summary = []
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

        self.record_request_event(
            "NEW_VIEW_SENT",
            extra={
                "ballot_term": ballot.term_id,
                "ballot_node": ballot.node_id,
                "accepted_messages": accepted_summary,
                "checkpoint_sequence": max_checkpoint_seq,
            },
        )

        # 3) Broadcast to all nodes
        for port, stub in self.peer_stubs.items():
            try:
                stub.NewView(new_view_msg)
                self.data.log(f"Sent NEW-VIEW to {port}")
            except Exception as e:
                self.data.log(f"Error sending NEW-VIEW to {port}: {e}")

        # 4) Transition to leader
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
                accepted_msg = consensus_pb2.AcceptedMessage(
                    ballot_number=current_ballot,
                    sequence_number=seq,
                    message=original_tuple.accept_val,
                    backup_node_id=self.data.port,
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
                    backup_node_id=self.data.port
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

            self.data.committed_log[seq] = message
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

            verdict = self.data.execute_transaction(request.transaction)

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
                self.peer_stubs[port] = stub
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

    # Helper Functions
    def _promise_ballot(self, ballot):
        if not self.data.is_enabled or self.data.is_failed:
            return
        promised = consensus_pb2.BallotNumber(
            term_id=ballot.term_id, node_id=ballot.node_id
        )
        self.data.promised_ballot = promised
        self.data._reset_leader_timer()

        # Ensure our own local ballot advances to at least the promised term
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


all_ports = [8001, 8002, 8003, 8004, 8005]
server_port_mapping = {"n1": 8001, "n2": 8002, "n3": 8003, "n4": 8004, "n5": 8005}
default_leader_node = "n1"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--checkpoint-period", type=int, default=10,
                        help="Number of commits between checkpoints (default: 10)")
    parser.add_argument("--enable-log-trimming", action="store_true",
                        help="Enable log trimming after checkpoints (default: disabled)")

    args = parser.parse_args()

    # Filter out own port from other ports
    other_ports = [p for p in all_ports if p != args.port]

    node_id = f"node_{args.port}"

    # Create and start Paxos node
    node = StableLeaderPaxosNode(
        node_id, args.port, other_ports, server_port_mapping[default_leader_node],
        checkpoint_period=args.checkpoint_period,
        enable_log_trimming=args.enable_log_trimming
    )

    if node.start_server():
        try:
            print(
                f"[{node_id}] Paxos node running on port {args.port}. Press Ctrl+C to stop."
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
