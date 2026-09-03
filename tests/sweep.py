#!/usr/bin/env python3
"""Run the full benchmark matrix and collect the results as JSON + a markdown table."""
import os, sys, json, subprocess, time

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(PROJECT, "tests", "results")
os.makedirs(OUT, exist_ok=True)

# label, txns, rw, cross, skew, concurrency, seed
CONFIGS = [
    ("conc50",      2000, 1.0, 0.1, 0.00,  50, 1),
    ("conc100",     4000, 1.0, 0.1, 0.00, 100, 1),
    ("conc200",     8000, 1.0, 0.1, 0.00, 200, 1),
    ("conc400",    12000, 1.0, 0.1, 0.00, 400, 1),
    ("conc600",    16000, 1.0, 0.1, 0.00, 600, 1),
    ("conc900",    16000, 1.0, 0.1, 0.00, 900, 1),
    ("cross0",     16000, 1.0, 0.0, 0.00, 600, 1),
    ("cross30",    12000, 1.0, 0.3, 0.00, 600, 1),
    ("cross50",     9000, 1.0, 0.5, 0.00, 600, 1),
    ("skew25",      4000, 1.0, 0.1, 0.25, 300, 1),
    ("skew50",      3000, 1.0, 0.1, 0.50, 300, 1),
    ("skew75",      3000, 1.0, 0.1, 0.75, 300, 1),
    ("conc600_s2", 16000, 1.0, 0.1, 0.00, 600, 2),
    ("conc600_s3", 16000, 1.0, 0.1, 0.00, 600, 3),
]


def main():
    only = set(sys.argv[1:])
    results = []
    for label, txns, rw, cross, skew, conc, seed in CONFIGS:
        if only and label not in only:
            continue
        js = os.path.join(OUT, f"{label}.json")
        print(f"### {label}: txns={txns} cross={cross} skew={skew} conc={conc} seed={seed}", flush=True)
        t0 = time.time()
        proc = subprocess.run(
            [sys.executable, "tests/bench.py", "--txns", str(txns), "--rw", str(rw),
             "--cross", str(cross), "--skew", str(skew), "--concurrency", str(conc),
             "--seed", str(seed), "--label", label, "--json", js],
            cwd=PROJECT, capture_output=True, text=True)
        if os.path.exists(js):
            with open(js) as f:
                r = json.load(f)
            results.append(r)
            print(f"    {r['throughput_tps']} tx/s total, {r['throughput_per_cluster_tps']}/cluster, "
                  f"p50={r['latency_ms']['p50']}ms p99={r['latency_ms']['p99']}ms, "
                  f"money_ok={r['money_ok']} mismatch={r['replica_mismatches']} "
                  f"({time.time() - t0:.0f}s)", flush=True)
        else:
            print(f"    FAILED\n{proc.stdout[-1500:]}\n{proc.stderr[-800:]}", flush=True)

    with open(os.path.join(OUT, "sweep.json"), "w") as f:
        json.dump(results, f, indent=2)

    rows = ["| config | cross-shard | skew | in flight | tx/s total | tx/s per cluster | p50 ms | p95 ms | p99 ms | money ok | replicas |",
            "|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in results:
        rows.append("| {} | {:.0%} | {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
            r["label"], r["cross"], r["skew"], r["concurrency"], r["throughput_tps"],
            r["throughput_per_cluster_tps"], r["latency_ms"]["p50"], r["latency_ms"]["p95"],
            r["latency_ms"]["p99"], "yes" if r["money_ok"] else "NO",
            "agree" if r["replica_mismatches"] == 0 else f'{r["replica_mismatches"]} MISMATCH'))
    table = "\n".join(rows)
    with open(os.path.join(OUT, "sweep.md"), "w") as f:
        f.write(table + "\n")
    print("\n" + table)
    return 0


if __name__ == "__main__":
    sys.exit(main())
