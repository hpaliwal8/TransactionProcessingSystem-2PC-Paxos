#!/usr/bin/env python3
"""End-to-end check of the correctness fixes, driving the real runner and nodes.

For every set in e2e_suite.csv: flush + restart all nodes, verify n1/n4/n7 were
elected, disable non-live nodes, run the set exactly as test_runner_enhanced does,
wait for every transaction, then compare balances on every live replica of the
affected clusters against the expected values and confirm no WAL entries remain.
"""
import os, sys, time, json, io, contextlib

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJECT)
sys.path.insert(0, PROJECT)

import grpc
from proto import consensus_pb2, consensus_pb2_grpc
from config.cluster_config import ClusterConfig
from csv_test_parser import CSVTestParser
from flush_system import full_flush
from test_runner_enhanced import EnhancedTestRunner
import query_db

SUITE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "e2e_suite.csv")
LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "e2e_runner_output.txt")
ALL_PORTS = list(range(8001, 8010))

# expected final balances per set, and which verdicts the runner should report
EXPECT = {
    1: {1000: 5, 1500: 15, 4000: 7, 4500: 13, 7000: 8, 7500: 12,
        1001: 3, 4001: 17, 4002: 6, 7002: 14, 1003: 10, 7003: 10,
        1004: 10, 1005: 10},  # intra-shard insufficient funds must not credit the receiver
    2: None,  # contended set: outcome order is timing dependent, checked via invariants
    3: {1100: 9, 1101: 11, 1102: 9, 1103: 11, 1104: 8, 4104: 12,
        1105: 9, 1106: 11, 1107: 9, 1108: 11},
    4: {1200: 9, 1201: 11},
    5: {1300: 10, 4300: 10, 1301: 8, 1302: 12},
    6: {1400: 9, 1401: 11, 1402: 9, 1403: 11},
}
EXPECT_VERDICTS = {
    1: {"success": 5, "failure": 2},
    2: None,  # intra-shard conflicts are skipped+retried (success); cross-shard may abort
    3: {"success": 5},
    4: {"success": 1},
    5: {"success": 1, "aborted": 1},
    6: {"success": 2},
}
# set 2 invariants: money is conserved across the touched accounts, the three
# intra-shard transfers always succeed, nothing times out or fails
CONSERVE = {2: ({2000, 2001, 2002, 5000}, 40, 3)}


def query(port, account, timeout=2.0):
    channel = grpc.insecure_channel(f"localhost:{port}")
    try:
        stub = consensus_pb2_grpc.PaxosServiceStub(channel)
        return stub.QueryBalance(
            consensus_pb2.BalanceQueryRequest(account_id=str(account)), timeout=timeout)
    finally:
        channel.close()


def wait_for_initial_leaders(timeout=20.0):
    """Every designated leader must answer a linearizable read itself."""
    probe = {1: 1, 2: 3001, 3: 6001}
    deadline = time.time() + timeout
    ok = {}
    while time.time() < deadline and len(ok) < 3:
        for cluster, port in ClusterConfig.INITIAL_LEADERS.items():
            if cluster in ok:
                continue
            try:
                r = query(port, probe[cluster], timeout=1.0)
                if r.success and r.leader_port == port:
                    ok[cluster] = time.time()
            except Exception:
                pass
        time.sleep(0.2)
    return ok


def final_live_nodes(test_set):
    live = set(test_set.live_nodes)
    for c in test_set.commands:
        if c.command_type == "fail":
            live.discard(c.data["node_id"])
        elif c.command_type == "recover":
            live.add(c.data["node_id"])
    return live


def replica_balances(account, live):
    cluster = ClusterConfig.get_cluster_for_account(account)
    out = {}
    for node in ClusterConfig.get_cluster_nodes(cluster):
        if node in live:
            out[node] = query_db.get_balance_from_node(cluster, node, account)
    return out


def wal_leftovers(live):
    """Live WAL entries per node: 'begin' records without a matching 'end'."""
    left = {}
    for node in live:
        path = f"node_data_{8000 + node}/wal.jsonl"
        try:
            with open(path) as f:
                pending = set()
                for line in f:
                    if not line.strip():
                        continue
                    rec = json.loads(line)
                    if rec.get("op") == "begin":
                        pending.add(rec["transaction_id"])
                    elif rec.get("op") == "end":
                        pending.discard(rec.get("transaction_id"))
            if pending:
                left[node] = sorted(pending)
        except FileNotFoundError:
            pass
    return left


def main():
    sets = CSVTestParser(SUITE).parse()
    if len(sys.argv) > 2 and sys.argv[1] == "--sets":
        wanted = {int(x) for x in sys.argv[2].split(",")}
        sets = [s for s in sets if s.set_number in wanted]
    runner = EnhancedTestRunner(SUITE)
    failures = []
    log = open(LOG, "w")

    for test_set in sets:
        n = test_set.set_number
        print(f"\n##### SET {n}: {len(test_set.commands)} commands, live={test_set.live_nodes}", flush=True)
        t0 = time.time()
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            procs = full_flush(restart=True, ports=ALL_PORTS)
        if procs:
            runner.active_processes.extend(procs)
        runner.reset_channels()
        log.write(buf.getvalue())

        leaders = wait_for_initial_leaders()
        if len(leaders) == 3:
            print(f"  initial leaders n1/n4/n7 confirmed ({time.time() - t0:.1f}s after flush)")
        else:
            failures.append((n, f"initial leaders not confirmed: {sorted(leaders)}"))
            print(f"  !! initial leaders confirmed only for clusters {sorted(leaders)}")

        disabled = [i for i in range(1, 10) if i not in test_set.live_nodes]
        for node in disabled:
            runner.disable_node(node, silent=True)
        if disabled:
            time.sleep(0.5)

        buf = io.StringIO()
        t1 = time.time()
        with contextlib.redirect_stdout(buf):
            runner.execute_test_set(test_set)
            runner._wait_for_pending_transactions()
        out = buf.getvalue()
        log.write(out)
        elapsed = time.time() - t1
        time.sleep(1.5)  # let backups apply the last commits

        verdicts = {}
        for line in out.splitlines():
            if "(SUCCESS" in line:
                verdicts["success"] = verdicts.get("success", 0) + 1
            elif "(FAILED" in line:
                verdicts["failure"] = verdicts.get("failure", 0) + 1
            elif "(ABORTED" in line:
                verdicts["aborted"] = verdicts.get("aborted", 0) + 1
            elif "giving up" in line:
                verdicts["timeout"] = verdicts.get("timeout", 0) + 1
        balance_lines = [l.strip() for l in out.splitlines() if l.strip().startswith("Balance(")]
        print(f"  verdicts={verdicts} expected={EXPECT_VERDICTS[n]}  ({elapsed:.1f}s)")
        for l in balance_lines:
            print(f"  read: {l}")
        live = final_live_nodes(test_set)

        if n in CONSERVE:
            accounts, total, min_success = CONSERVE[n]
            if set(verdicts) - {"success", "aborted"} or verdicts.get("success", 0) < min_success:
                failures.append((n, f"unexpected verdicts {verdicts}"))
            balances = {}
            for account in sorted(accounts):
                got = replica_balances(account, live)
                if len(set(got.values())) != 1:
                    failures.append((n, f"replicas disagree on {account}: {got}"))
                balances[account] = next(iter(got.values()))
            print(f"  balances {balances} sum={sum(balances.values())} (expected {total})")
            if sum(balances.values()) != total:
                failures.append((n, f"money not conserved: {balances}"))
        else:
            if verdicts != EXPECT_VERDICTS[n]:
                failures.append((n, f"verdicts {verdicts} != {EXPECT_VERDICTS[n]}"))
            bad = []
            for account, expected in EXPECT[n].items():
                got = replica_balances(account, live)
                if any(v != expected for v in got.values()):
                    bad.append((account, expected, got))
            if bad:
                for account, expected, got in bad:
                    print(f"  !! account {account}: expected {expected}, replicas {got}")
                    failures.append((n, f"account {account} expected {expected} got {got}"))
            else:
                print(f"  balances OK on all live replicas ({len(EXPECT[n])} accounts)")

        left = wal_leftovers(live)
        if left:
            print(f"  !! WAL entries left: {left}")
            failures.append((n, f"WAL leftovers {left}"))
        else:
            print("  WAL clean on all live nodes")

    runner.cleanup()
    log.close()
    print("\n##### RESULT:", "PASS" if not failures else f"{len(failures)} FAILURE(S)")
    for n, msg in failures:
        print(f"  set {n}: {msg}")
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
