#!/usr/bin/env python3
"""Unit checks for the two money-losing 2PC bugs, without a database or gRPC server.

1. Participant: a duplicate PREPARE must never be answered "prepared" before the
   Paxos decision exists; it waits on the in-flight instance and then reports the
   same decision, and after the decision it is answered from the record.
2. Coordinator: the participant's answer and the PREPARE timeout race; only the
   first decision is sequenced.
"""
import os, sys, threading, time, queue
from types import SimpleNamespace

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJECT)
sys.path.insert(0, PROJECT)

from proto import consensus_pb2
from server.node_server import PaxosServiceImplementation, PaxosNodeData


def make_handler():
    data = SimpleNamespace(
        is_enabled=True, is_active=True, is_leader=True, port=8004,
        pending_2pc_prepare_lock=threading.Lock(),
        pending_2pc_prepare_verdicts={},
        twopc_prepare_results={},
        client_request_queue=queue.Queue(),
        participant=SimpleNamespace(handle_prepare=lambda **kw: (True, "PREPARED")),
        log=lambda msg: None,
        get_current_leader_port=lambda: 8004,
    )
    node = SimpleNamespace(is_failed=lambda: False)
    return PaxosServiceImplementation(data, node), data


def prepare_request(txn_id):
    return consensus_pb2.TwoPCPrepareRequest(
        transaction_id=txn_id,
        transaction=consensus_pb2.Transaction(sender_id="1000", receiver_id="4000", amount=3),
        coordinator_cluster_id=1, coordinator_port=8001)


def test_duplicate_prepare_waits_for_decision():
    handler, data = make_handler()
    req = prepare_request("t1")
    results = {}

    def call(name):
        results[name] = handler.TwoPCPrepare(req, None)

    first = threading.Thread(target=call, args=("first",)); first.start()
    time.sleep(0.2)
    dup = threading.Thread(target=call, args=("dup",)); dup.start()
    time.sleep(0.3)
    assert "dup" not in results, "duplicate PREPARE answered before any decision existed"
    assert data.client_request_queue.qsize() == 1, "duplicate must not start a second Paxos instance"

    handler._signal_prepare_verdict("2PC_PREPARE_t1", "aborted")
    first.join(2); dup.join(2)
    assert results["first"].prepared is False and results["dup"].prepared is False, results
    late = handler.TwoPCPrepare(req, None)
    assert late.prepared is False and "Already decided" in late.message, late
    print("  ok: duplicate PREPARE waits, then mirrors the decision (aborted)")

    handler, data = make_handler()
    req = prepare_request("t2")
    t = threading.Thread(target=call, args=("only",)); t.start()
    time.sleep(0.2)
    handler._signal_prepare_verdict("2PC_PREPARE_t2", "success")
    t.join(2)
    assert results["only"].prepared is True
    assert handler.TwoPCPrepare(req, None).prepared is True
    print("  ok: after a success decision, retries are answered prepared=True from the record")


def test_coordinator_single_decision():
    d = PaxosNodeData.__new__(PaxosNodeData)
    d.twopc_lock = threading.Lock()
    d.twopc_decisions = {}
    assert d._decide_2pc("x", "A") is True
    assert d._decide_2pc("x", "C") is False, "second decision must be ignored"
    assert d._decide_2pc("y", "C") is True
    assert d._decide_2pc("y", "A") is False
    print("  ok: coordinator records exactly one decision per transaction")


def test_txn_id_is_shared_across_phases():
    req = consensus_pb2.RequestMessage(client_id="batch1_cmd7_txn_1000_4000_3", timestamp=1234)
    base = PaxosNodeData.txn_id_for_request(req)
    for prefix in ("2PC_PREPARE_", "2PC_COMMIT_", "2PC_ABORT_"):
        phased = consensus_pb2.RequestMessage(client_id=prefix + base, timestamp=999)
        assert PaxosNodeData.txn_id_for_request(phased) == base
    print("  ok: PREPARE/COMMIT/ABORT entries resolve to the same txn id as the client request")


if __name__ == "__main__":
    test_duplicate_prepare_waits_for_decision()
    test_coordinator_single_decision()
    test_txn_id_is_shared_across_phases()
    print("ALL UNIT CHECKS PASSED")
