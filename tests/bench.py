#!/usr/bin/env python3
"""Repeatable throughput/latency benchmark using the real runner and nodes.

Usage: python3 tests/bench.py [--txns N] [--rw 1.0] [--cross 0.1] [--skew 0.0]
                             [--concurrency 50] [--seed 1] [--label name]

Flushes and restarts all nine nodes, generates a SmallBank-style workload with the
project's generator, runs it exactly as test_runner_enhanced does, and reports the
runner's own throughput/latency numbers plus a conservation check (total money in
the system must stay at 9000 accounts x 10).
"""
import os, sys, time, io, json, contextlib, argparse, statistics, subprocess

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJECT)
sys.path.insert(0, PROJECT)

import psycopg2
from benchmark.smallbank_generator import generate_workload, write_csv
from csv_test_parser import CSVTestParser
from flush_system import full_flush
from test_runner_enhanced import EnhancedTestRunner
from config.cluster_config import ClusterConfig

ALL_PORTS = list(range(8001, 8010))


def total_money():
    total = 0
    per_cluster = {}
    for cluster in (1, 2, 3):
        conn = psycopg2.connect(host="localhost", port=5432, database=f"paxos_c{cluster}_n1",
                                user="postgres", password="postgres")
        cur = conn.cursor()
        cur.execute("SELECT COALESCE(SUM(balance), 0), COUNT(*) FROM accounts")
        s, n = cur.fetchone()
        per_cluster[cluster] = (int(s), int(n))
        total += int(s)
        cur.close(); conn.close()
    return total, per_cluster


def replicas_agree(sample=200):
    """Compare a sample of modified accounts across the three replicas of each cluster."""
    mismatches = 0
    for cluster in (1, 2, 3):
        rows = {}
        for node in (1, 2, 3):
            conn = psycopg2.connect(host="localhost", port=5432, database=f"paxos_c{cluster}_n{node}",
                                    user="postgres", password="postgres")
            cur = conn.cursor()
            cur.execute("SELECT account_id, balance FROM accounts WHERE balance <> 10 ORDER BY account_id LIMIT %s", (sample,))
            rows[node] = dict(cur.fetchall())
            cur.close(); conn.close()
        keys = set().union(*rows.values())
        for k in keys:
            vals = {rows[n].get(k) for n in (1, 2, 3)}
            if len(vals) != 1:
                mismatches += 1
    return mismatches


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--txns", type=int, default=500)
    ap.add_argument("--rw", type=float, default=1.0)
    ap.add_argument("--cross", type=float, default=0.1)
    ap.add_argument("--skew", type=float, default=0.0)
    ap.add_argument("--concurrency", type=int, default=50)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--label", default="run")
    ap.add_argument("--settle", type=float, default=2.0, help="seconds to wait for replicas after the run")
    ap.add_argument("--json", default=None, help="write the metrics of this run to a JSON file")
    args = ap.parse_args()

    csv_path = os.path.join(PROJECT, "benchmark", "bench_workload.csv")
    commands = generate_workload(args.txns, args.rw, args.cross, args.skew, seed=args.seed)
    write_csv(commands, csv_path)
    test_set = CSVTestParser(csv_path).parse()[0]

    runner = EnhancedTestRunner(csv_path, concurrency=args.concurrency)
    runner.quiet = True  # outcomes are counted by the runner; no per-transaction output
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        procs = full_flush(restart=True, ports=ALL_PORTS)
    if procs:
        runner.active_processes.extend(procs)
    runner.reset_channels()
    time.sleep(3.0)  # leaders settle

    t0 = time.time()
    with contextlib.redirect_stdout(buf):
        runner.execute_test_set(test_set)
        runner._wait_for_pending_transactions()
    wall = time.time() - t0
    time.sleep(args.settle)

    out = buf.getvalue()
    verdicts = dict(runner.verdict_counts)
    retries = sum(1 for line in out.splitlines() if "Response received" in line)  # informational

    lat_ms = sorted(l * 1000 for l in runner.latencies)
    elapsed = (runner.last_response_time - runner.first_send_time) if runner.first_send_time and runner.last_response_time else wall
    thr = runner.responses / elapsed if elapsed > 0 else 0.0
    def pct(q):
        return lat_ms[int(q * (len(lat_ms) - 1))] if lat_ms else 0.0
    p50, p95, p99 = pct(0.50), pct(0.95), pct(0.99)
    committed = verdicts.get("success", 0)
    thr_committed = committed / elapsed if elapsed > 0 else 0.0
    money, per_cluster = total_money()
    mism = replicas_agree()

    log_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), f"bench_{args.label}.log")
    with open(log_path, "w") as f:
        f.write(out)

    print(f"[{args.label}] txns={args.txns} rw={args.rw} cross={args.cross} skew={args.skew} conc={args.concurrency}")
    print(f"  verdicts        : {verdicts}")
    print(f"  responses       : {runner.responses}/{runner.total_requests} in {elapsed:.2f}s (wall {wall:.2f}s)")
    print(f"  throughput      : {thr:.1f} tx/s total ({thr / 3:.1f} per cluster avg)")
    print(f"  committed       : {committed} ({thr_committed:.1f} tx/s, {100.0 * committed / max(runner.responses, 1):.1f}% of responses)")
    print(f"  latency ms      : avg={statistics.mean(lat_ms) if lat_ms else 0:.1f} p50={p50:.1f} p95={p95:.1f} p99={p99:.1f} max={lat_ms[-1] if lat_ms else 0:.1f}")
    print(f"  money           : {money} (expected 90000) per-cluster={per_cluster}")
    print(f"  replica mismatch: {mism}")
    if args.json:
        with open(args.json, "w") as f:
            json.dump({
                "label": args.label, "txns": args.txns, "rw": args.rw, "cross": args.cross,
                "skew": args.skew, "concurrency": args.concurrency, "seed": args.seed,
                "responses": runner.responses, "requests": runner.total_requests,
                "elapsed_s": round(elapsed, 3), "wall_s": round(wall, 3),
                "throughput_tps": round(thr, 1), "throughput_per_cluster_tps": round(thr / 3, 1),
                "committed": committed, "committed_tps": round(thr_committed, 1),
                "latency_ms": {"avg": round(statistics.mean(lat_ms), 1) if lat_ms else 0,
                               "p50": round(p50, 1), "p95": round(p95, 1),
                               "p99": round(p99, 1), "max": round(lat_ms[-1], 1) if lat_ms else 0},
                "verdicts": verdicts, "money_total": money, "money_ok": money == 90000,
                "replica_mismatches": mism,
            }, f, indent=2)
    runner.cleanup()
    ok = money == 90000 and mism == 0 and verdicts.get("timeout", 0) == 0
    print(f"  {'OK' if ok else 'PROBLEM'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
