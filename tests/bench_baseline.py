#!/usr/bin/env python3
"""Benchmark the ORIGINAL (git HEAD) implementation, for a same-machine before/after.

Uses only the API the original test_runner_enhanced.py exposes, so it can run while
the optimized sources are stashed. Run it with the tracked sources reverted:

    git stash push server/node_server.py storage/ transaction/ config/ proto/ test_runner_enhanced.py
    python3 tests/bench_baseline.py --txns 500 --json tests/results/baseline.json
    git stash pop
"""
import os, sys, time, io, json, contextlib, argparse, statistics

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJECT); sys.path.insert(0, PROJECT)

import psycopg2
from benchmark.smallbank_generator import generate_workload, write_csv
from csv_test_parser import CSVTestParser
from flush_system import full_flush
from test_runner_enhanced import EnhancedTestRunner

ALL_PORTS = list(range(8001, 8010))


def total_money():
    total = 0
    for cluster in (1, 2, 3):
        conn = psycopg2.connect(host="localhost", port=5432, database=f"paxos_c{cluster}_n1",
                                user="postgres", password="postgres")
        cur = conn.cursor()
        cur.execute("SELECT COALESCE(SUM(balance), 0) FROM accounts")
        total += int(cur.fetchone()[0])
        cur.close(); conn.close()
    return total


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--txns", type=int, default=500)
    ap.add_argument("--rw", type=float, default=1.0)
    ap.add_argument("--cross", type=float, default=0.1)
    ap.add_argument("--skew", type=float, default=0.0)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--label", default="baseline")
    ap.add_argument("--json", default=None)
    args = ap.parse_args()

    csv_path = os.path.join(PROJECT, "benchmark", "bench_workload.csv")
    write_csv(generate_workload(args.txns, args.rw, args.cross, args.skew, seed=args.seed), csv_path)
    test_set = CSVTestParser(csv_path).parse()[0]

    runner = EnhancedTestRunner(csv_path)  # original signature: concurrency is fixed at 50
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        procs = full_flush(restart=True, ports=ALL_PORTS)
    if procs:
        runner.active_processes.extend(procs)
    time.sleep(3.0)

    t0 = time.time()
    with contextlib.redirect_stdout(buf):
        runner.execute_test_set(test_set)
        runner._wait_for_pending_transactions()
    wall = time.time() - t0
    time.sleep(2.0)

    out = buf.getvalue()
    verdicts = {}
    for line in out.splitlines():
        for tag, key in (("(SUCCESS", "success"), ("(FAILED", "failure"),
                         ("(ABORTED", "aborted"), ("giving up", "timeout")):
            if tag in line:
                verdicts[key] = verdicts.get(key, 0) + 1

    lat_ms = sorted(l * 1000 for l in runner.latencies)
    elapsed = (runner.last_response_time - runner.first_send_time) \
        if runner.first_send_time and runner.last_response_time else wall
    thr = runner.responses / elapsed if elapsed > 0 else 0.0

    def pct(q):
        return lat_ms[int(q * (len(lat_ms) - 1))] if lat_ms else 0.0

    money = total_money()
    result = {
        "label": args.label, "txns": args.txns, "cross": args.cross, "skew": args.skew,
        "concurrency": 50, "seed": args.seed,
        "responses": runner.responses, "requests": runner.total_requests,
        "elapsed_s": round(elapsed, 3), "wall_s": round(wall, 3),
        "throughput_tps": round(thr, 1), "throughput_per_cluster_tps": round(thr / 3, 1),
        "committed": verdicts.get("success", 0),
        "latency_ms": {"avg": round(statistics.mean(lat_ms), 1) if lat_ms else 0,
                       "p50": round(pct(.5), 1), "p95": round(pct(.95), 1),
                       "p99": round(pct(.99), 1), "max": round(lat_ms[-1], 1) if lat_ms else 0},
        "verdicts": verdicts, "money_total": money, "money_ok": money == 90000,
    }
    print(json.dumps(result, indent=2))
    if args.json:
        os.makedirs(os.path.dirname(args.json), exist_ok=True)
        with open(args.json, "w") as f:
            json.dump(result, f, indent=2)
    runner.cleanup()
    return 0


if __name__ == "__main__":
    sys.exit(main())
