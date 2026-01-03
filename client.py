# client.py
import sys
import grpc
import threading
import time
import argparse
from concurrent.futures import ThreadPoolExecutor
from utils.input import extract_test_data
from proto import consensus_pb2
from proto import consensus_pb2_grpc
from client.shard_router import ShardRouter
from config.cluster_config import ClusterConfig

_client_registry = {}
_client_server = None
_client_server_lock = threading.Lock()


class SetRuntime:
    def __init__(self, set_number, segments):
        self.set_number = set_number
        self.segments = segments
        self._lock = threading.Lock()
        self._segment_events = [threading.Event() for _ in segments]
        self._segment_done_events = [threading.Event() for _ in segments]
        self._remaining = [len(seg.get("transactions", [])) for seg in segments]

    def open_segment(self, index):
        with self._lock:
            if index >= len(self.segments):
                return
            event = self._segment_events[index]
            if event.is_set():
                return
            if self._remaining[index] == 0:
                self._segment_done_events[index].set()
            event.set()

    def wait_for_segment_start(self, index):
        if index < len(self._segment_events):
            self._segment_events[index].wait()

    def mark_transaction_done(self, index):
        with self._lock:
            if index >= len(self._remaining):
                return
            if self._remaining[index] == 0:
                return
            self._remaining[index] -= 1
            if self._remaining[index] == 0:
                self._segment_done_events[index].set()

    def wait_for_segment_done(self, index):
        if index < len(self._segment_done_events):
            self._segment_done_events[index].wait()

    def segment_requires_lf(self, index):
        if index < len(self.segments):
            return self.segments[index].get("lf_after", False)
        return False

    def advance(self, index):
        next_index = index + 1
        if next_index < len(self.segments):
            self.open_segment(next_index)

    @property
    def segment_count(self):
        return len(self.segments)


def build_segment_plan(all_sets):
    plan = {}
    for set_number, payload in all_sets.items():
        entries = payload.get("transactions", [])
        segments = []
        current = []
        for entry in entries:
            if entry == "LF":
                segments.append({"transactions": current, "lf_after": True})
                current = []
                continue
            txn = {
                "sender": entry.get("sender"),
                "receiver": entry.get("receiver"),
                "amount": entry.get("amount"),
            }
            current.append(txn)
        segments.append({"transactions": current, "lf_after": False})
        plan[set_number] = segments
    return plan


_SEGMENT_PLAN = {}
_SET_RUNTIMES = {}
_SET_RUNTIMES_LOCK = threading.Lock()


def get_set_runtime(set_number):
    with _SET_RUNTIMES_LOCK:
        runtime = _SET_RUNTIMES.get(set_number)
        if runtime is None:
            segments = _SEGMENT_PLAN.get(
                set_number, [{"transactions": [], "lf_after": False}]
            )
            runtime = SetRuntime(set_number, segments)
            _SET_RUNTIMES[set_number] = runtime
        return runtime

class ClientData:

    def __init__(
        self,
        sender_id,
        all_sets,
        segment_plan,
        server_ports,
        start_set,
        is_primary=False,
    ):
        self.sender_id = sender_id
        self.servers = server_ports
        self.is_primary = is_primary

        self.all_sets = all_sets or {}
        self.segment_plan = segment_plan or {}
        self.set_numbers = sorted(self.all_sets.keys())
        if not self.set_numbers:
            raise ValueError("No transaction sets available")

        if start_set in self.set_numbers:
            self.current_set_idx = self.set_numbers.index(start_set)
        else:
            self.current_set_idx = 0
        self.current_set = self.set_numbers[self.current_set_idx]

        self.segment_transactions = {}
        self._load_current_set()

        self.completed = []
        self.lock = threading.Lock()
        self.response_event = threading.Event()
        self.next_set_event = threading.Event()
        self.known_leader = server_ports[0]
        self.response_timeout = 3  # seconds

    def _load_current_set(self):
        self._prepare_set_transactions(self.current_set)

    def _prepare_set_transactions(self, set_number):
        if set_number in self.segment_transactions:
            return
        segments = self.segment_plan.get(set_number, [])
        per_segment = []
        base_ts = int(time.time() * 1000) % 1_000_000
        local_index = 0
        for idx, segment in enumerate(segments):
            sender_txns = []
            for entry in segment.get("transactions", []):
                if entry.get("sender") != self.sender_id:
                    continue
                txn_copy = dict(entry)
                txn_copy["_segment_index"] = idx
                txn_copy["_set_number"] = set_number
                txn_copy["_stable_ts"] = set_number * 1_000_000 + base_ts + local_index
                txn_copy["_order_index"] = local_index
                sender_txns.append(txn_copy)
                local_index += 1
            per_segment.append(sender_txns)
        self.segment_transactions[set_number] = per_segment

    def transactions_for_segment(self, set_number, segment_index):
        segments = self.segment_transactions.get(set_number)
        if not segments:
            return []
        if segment_index >= len(segments):
            return []
        return segments[segment_index]

    def advance_to_next_set(self):
        if self.current_set_idx + 1 >= len(self.set_numbers):
            return False
        self.current_set_idx += 1
        self.current_set = self.set_numbers[self.current_set_idx]
        self._load_current_set()
        return True


class GlobalClientService(consensus_pb2_grpc.PaxosServiceServicer):
    def Response(self, request, context):
        result = request.result
        client_id = result.client_id
        data = _client_registry.get(client_id)
        if data is None:
            return consensus_pb2.Empty()

        txn = result.request.transaction
        with data.lock:
            data.completed.append((txn, result.verdict))
            if result.ballot_number and result.ballot_number.node_id:
                data.known_leader = result.ballot_number.node_id
        data.response_event.set()
        print(
            f"[{client_id}] Received response: verdict={result.verdict}, seq={getattr(result.request, 'sequence_number', None)}"
        )
        return consensus_pb2.Empty()

    def StartNextSet(self, request, context):
        for data in _client_registry.values():
            data.next_set_event.set()
        return consensus_pb2.Empty()


def _ensure_client_server(listen_port=9001):
    global _client_server
    with _client_server_lock:
        if _client_server is not None:
            return
        service = GlobalClientService()
        server = grpc.server(ThreadPoolExecutor(max_workers=10))
        consensus_pb2_grpc.add_PaxosServiceServicer_to_server(service, server)
        bound_port = server.add_insecure_port(f"localhost:{listen_port}")
        if bound_port == 0:
            raise RuntimeError("Failed to bind client RPC server")
        server.start()
        _client_server = server


def _register_client(data: ClientData, listen_port):
    _ensure_client_server(listen_port)
    _client_registry[data.sender_id] = data


def _unregister_client(sender_id):
    _client_registry.pop(sender_id, None)

class PaxosClient(threading.Thread):
    def __init__(
        self,
        sender_id,
        all_sets,
        segment_plan,
        server_ports,
        start_set,
        listen_port=9001,
        is_primary=False,
    ):
        super().__init__(daemon=True)
        self.data = ClientData(
            sender_id,
            all_sets,
            segment_plan,
            server_ports,
            start_set,
            is_primary=is_primary,
        )
        self.listen_port = listen_port
        _register_client(self.data, listen_port)

        # Shard routing for multi-cluster support
        self.shard_router = ShardRouter()

        # gRPC stubs for all nodes
        self.stubs = {
            p: consensus_pb2_grpc.PaxosServiceStub(grpc.insecure_channel(f'localhost:{p}'))
            for p in server_ports
        }

    def run(self):
        while True:
            set_number = self.data.current_set
            runtime = get_set_runtime(set_number)
            print(f"[{self.data.sender_id}] Processing set {set_number}")

            if runtime.segment_count > 0 and self.data.is_primary:
                runtime.open_segment(0)

            for segment_index in range(runtime.segment_count):
                runtime.wait_for_segment_start(segment_index)

                transactions = self.data.transactions_for_segment(
                    set_number, segment_index
                )
                for txn in transactions:
                    self._send_with_retry(txn)
                    runtime.mark_transaction_done(segment_index)

                if self.data.is_primary:
                    runtime.wait_for_segment_done(segment_index)
                    if runtime.segment_requires_lf(segment_index):
                        self._trigger_leader_failure(set_number, segment_index)
                    runtime.advance(segment_index)

            print(f"[{self.data.sender_id}] Awaiting next set…")
            self.data.next_set_event.wait()
            self.data.next_set_event.clear()
            if not self.data.advance_to_next_set():
                print(f"[{self.data.sender_id}] No more sets. Exiting.")
                break
        _unregister_client(self.data.sender_id)

    def _build_message(self, txn):
        return consensus_pb2.RequestMessage(
            client_id=self.data.sender_id,
            transaction=consensus_pb2.Transaction(
                sender_id=txn["sender"],
                receiver_id=txn["receiver"],
                amount=txn["amount"],
            ),
            timestamp=txn.get("_stable_ts", int(time.time())),
        )

    def _send_with_retry(self, txn):
        attempts = 0
        while True:
            self.data.response_event.clear()
            if attempts == 0:
                self._send_to_known_leader(txn)
            else:
                print(
                    f"[{self.data.sender_id}] Timeout waiting for response; broadcasting retry #{attempts}"
                )
                self._broadcast_request(txn)

            if self.data.response_event.wait(timeout=self.data.response_timeout):
                if attempts > 0:
                    print(f"[{self.data.sender_id}] Received response after retry")
                return

            with self.data.lock:
                self.data.completed.append((txn, "timeout"))
            attempts += 1

    def _send_to_known_leader(self, txn):
        """Route transaction to appropriate cluster using ShardRouter."""
        sender = txn["sender"]
        receiver = txn["receiver"]

        # Use ShardRouter to determine correct cluster and port
        # For transfers, always route to sender's cluster (coordinator)
        cluster_id, leader_port, is_cross_shard = self.shard_router.route_transfer(sender, receiver)

        if is_cross_shard:
            print(f"[{self.data.sender_id}] Cross-shard transaction: "
                  f"{sender} -> {receiver}, routing to cluster {cluster_id} (coordinator)")

        stub = self.stubs.get(leader_port)
        if not stub:
            print(f"[{self.data.sender_id}] No stub for leader port {leader_port}, broadcasting")
            self._broadcast_request(txn)
            return

        try:
            stub.Request(self._build_message(txn))
        except Exception as e:
            print(f"[{self.data.sender_id}] Failed to send to leader {leader_port}: {e}")
            self._broadcast_request(txn)

    def _broadcast_request(self, txn):
        for port, stub in self.stubs.items():
            try:
                stub.Request(self._build_message(txn))
            except Exception:
                continue

    def _trigger_leader_failure(self, set_number, segment_index):
        print(
            f"[{self.data.sender_id}] Triggering leader failure for set "
            f"{set_number} after segment {segment_index}"
        )
        for port, stub in self.stubs.items():
            try:
                stub.LeaderFailure(consensus_pb2.LeaderFailureMessage())
            except Exception:
                continue

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--set", type=int, default=1)
    parser.add_argument(
        "--csv",
        type=str,
        default="./testcases.csv",
        help="Path to CSV file containing client transaction sets",
    )
    args = parser.parse_args()

    all_sets = extract_test_data(args.csv)
    if not all_sets:
        print("No test data found in CSV")
        sys.exit(1)

    _SEGMENT_PLAN = build_segment_plan(all_sets)
    with _SET_RUNTIMES_LOCK:
        _SET_RUNTIMES.clear()

    senders = sorted(
        {
            txn["sender"]
            for payload in all_sets.values()
            for txn in payload.get("transactions", [])
            if txn != "LF"
        }
    )

    # Updated for 9 nodes across 3 clusters
    server_ports = ClusterConfig.get_all_ports()  # [8001...8009]

    clients = []
    for idx, sender in enumerate(senders):
        client = PaxosClient(
            sender,
            all_sets,
            _SEGMENT_PLAN,
            server_ports,
            start_set=args.set,
            listen_port=9001,
            is_primary=(idx == 0),
        )
        client.start()
        clients.append(client)

    for c in clients:
        c.join()
