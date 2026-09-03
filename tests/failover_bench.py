#!/usr/bin/env python3
"""Leader-failover benchmark: how long the cluster stops committing when its leader dies.

Sends a steady stream of intra-shard transactions to cluster 1, disables the leader
mid-stream, and measures the gap in the client's stream of successful responses
(election plus the client's re-route), then confirms service resumes.
"""
import os, sys, time, json, argparse, threading, io, contextlib, glob
from datetime import datetime

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJECT); sys.path.insert(0, PROJECT)

import psycopg2
from flush_system import full_flush
from test_runner_enhanced import EnhancedTestRunner

ALL_PORTS = list(range(8001, 8010))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=12.0)
    ap.add_argument("--rate", type=float, default=100.0, help="transactions per second offered")
    ap.add_argument("--kill-at", type=float, default=4.0, help="seconds into the run to disable the leader")
    ap.add_argument("--client-timeout", type=float, default=None,
                    help="client retry timeout in seconds (default: the runner's 5 s)")
    ap.add_argument("--json", default=None)
    args = ap.parse_args()

    csv_path = os.path.join(PROJECT, "benchmark", "bench_workload.csv")
    if not os.path.exists(csv_path):
        with open(csv_path, "w") as f:
            f.write('Set Number,Transactions,Live Nodes\n1,"(1, 2, 1)","[n1, n2, n3]"\n')

    runner = EnhancedTestRunner(csv_path, concurrency=64)
    runner.quiet = True
    if args.client_timeout:
        runner.REQUEST_TIMEOUT = args.client_timeout
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        procs = full_flush(restart=True, ports=ALL_PORTS) or []
    runner.active_processes.extend(procs)
    runner.reset_channels()
    time.sleep(3.0)

    events = []  # (timestamp, verdict)
    lock = threading.Lock()
    stop = threading.Event()

    def submit(i):
        sender = 1 + (i * 2) % 2800
        receiver = sender + 1
        # runner.quiet suppresses per-transaction output; redirect_stdout is not
        # thread-safe (it swaps the global stream) and would swallow this script's own output.
        v = runner.send_transaction_with_retry(
            sender, receiver, 1, f"fo_{i}", "linearizable", max_retry_time=20.0)
        with lock:
            events.append((time.time(), v))

    t_start = time.time()
    killed_at = None
    i = 0
    interval = 1.0 / args.rate
    while time.time() - t_start < args.seconds and not stop.is_set():
        runner.transaction_executor.submit(submit, i)
        i += 1
        if killed_at is None and time.time() - t_start >= args.kill_at:
            runner.fail_node(1)  # disable the cluster-1 leader
            killed_at = time.time()
        time.sleep(interval)
    time.sleep(6.0)  # let in-flight work drain

    with lock:
        ok = sorted(t for t, v in events if v == "success")
    gaps = [(ok[k + 1] - ok[k], ok[k]) for k in range(len(ok) - 1)]
    max_gap, gap_at = max(gaps, default=(0.0, 0.0))
    after_kill = [t for t in ok if killed_at and t > killed_at]
    resume_s = (after_kill[0] - killed_at) if after_kill and killed_at else None

    # Server-side election latency: first NEW-VIEW any cluster-1 node sent after the kill
    election_ms = None
    new_leader = None
    for path in sorted(glob.glob("node_data_800[123]/request_log.jsonl")):
        try:
            with open(path) as f:
                for line in f:
                    if '"NEW_VIEW_SENT"' not in line:
                        continue
                    ev = json.loads(line)
                    t = datetime.fromisoformat(ev["timestamp"]).timestamp()
                    if killed_at and t > killed_at:
                        ms = (t - killed_at) * 1000.0
                        if election_ms is None or ms < election_ms:
                            election_ms, new_leader = ms, path.split("_")[2].split("/")[0]
                        break
        except Exception:
            pass

    money = 0
    for cluster in (1, 2, 3):
        conn = psycopg2.connect(host="localhost", port=5432, database=f"paxos_c{cluster}_n1",
                                user="postgres", password="postgres")
        cur = conn.cursor(); cur.execute("SELECT COALESCE(SUM(balance), 0) FROM accounts")
        money += int(cur.fetchone()[0]); cur.close(); conn.close()

    result = {
        "offered_rate_tps": args.rate,
        "client_retry_timeout_s": runner.REQUEST_TIMEOUT,
        "election_ms": round(election_ms, 1) if election_ms is not None else None,
        "new_leader": new_leader,
        "money_total": money, "money_ok": money == 90000,
        "submitted": i,
        "succeeded": len(ok),
        "leader_disabled_at_s": round(killed_at - t_start, 2) if killed_at else None,
        "service_gap_s": round(max_gap, 3),
        "first_commit_after_failure_s": round(resume_s, 3) if resume_s is not None else None,
        "commits_after_failure": len(after_kill),
        "steady_state_gap_p99_s": round(sorted(g for g, _ in gaps)[int(0.99 * (len(gaps) - 1))], 3) if gaps else None,
    }
    print(json.dumps(result, indent=2))
    if args.json:
        with open(args.json, "w") as f:
            json.dump(result, f, indent=2)
    runner.cleanup()
    return 0


if __name__ == "__main__":
    sys.exit(main())
