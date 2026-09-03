#!/usr/bin/env python3
"""Read-only (balance) transaction benchmark: latency and throughput.

Reads are served by the cluster leader without running consensus, so this measures
the leader-served read path end to end, from a client process to the leader and back.
"""
import os, sys, time, json, statistics, argparse, threading, io, contextlib

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.chdir(PROJECT); sys.path.insert(0, PROJECT)

import grpc
from proto import consensus_pb2, consensus_pb2_grpc
from config.cluster_config import ClusterConfig
from flush_system import full_flush

ALL_PORTS = list(range(8001, 8010))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reads", type=int, default=3000)
    ap.add_argument("--threads", type=int, default=32)
    ap.add_argument("--json", default=None)
    ap.add_argument("--no-flush", action="store_true")
    args = ap.parse_args()

    procs = []
    if not args.no_flush:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            procs = full_flush(restart=True, ports=ALL_PORTS) or []
        time.sleep(3.0)

    leaders = dict(ClusterConfig.INITIAL_LEADERS)  # cluster -> port
    stubs = {c: consensus_pb2_grpc.PaxosServiceStub(grpc.insecure_channel(f"localhost:{p}"))
             for c, p in leaders.items()}

    def read(account):
        cluster = ClusterConfig.get_cluster_for_account(account)
        t0 = time.perf_counter()
        r = stubs[cluster].QueryBalance(
            consensus_pb2.BalanceQueryRequest(account_id=str(account)), timeout=5.0)
        return (time.perf_counter() - t0) * 1000.0, r.success

    for a in (1, 3001, 6001):  # warm the channels
        read(a)

    # 1) sequential latency
    seq_lat = []
    for i in range(300):
        lat, ok = read(1 + (i * 37) % 9000)
        if ok:
            seq_lat.append(lat)
    seq_lat.sort()

    # 2) concurrent throughput
    lat, errors, lock = [], [0], threading.Lock()
    per_thread = args.reads // args.threads

    def worker(w):
        local = []
        for i in range(per_thread):
            try:
                ms, ok = read(1 + ((w * 7919) + i * 37) % 9000)
                if ok:
                    local.append(ms)
                else:
                    with lock:
                        errors[0] += 1
            except Exception:
                with lock:
                    errors[0] += 1
        with lock:
            lat.extend(local)

    threads = [threading.Thread(target=worker, args=(w,)) for w in range(args.threads)]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - t0
    lat.sort()

    def pct(xs, q):
        return xs[int(q * (len(xs) - 1))] if xs else 0.0

    result = {
        "reads": len(lat), "threads": args.threads, "errors": errors[0],
        "elapsed_s": round(elapsed, 3),
        "throughput_tps": round(len(lat) / elapsed, 1) if elapsed else 0,
        "concurrent_latency_ms": {"avg": round(statistics.mean(lat), 2) if lat else 0,
                                  "p50": round(pct(lat, .5), 2), "p95": round(pct(lat, .95), 2),
                                  "p99": round(pct(lat, .99), 2)},
        "sequential_latency_ms": {"avg": round(statistics.mean(seq_lat), 2) if seq_lat else 0,
                                  "p50": round(pct(seq_lat, .5), 2), "p95": round(pct(seq_lat, .95), 2)},
    }
    print(json.dumps(result, indent=2))
    if args.json:
        with open(args.json, "w") as f:
            json.dump(result, f, indent=2)

    for p in procs:
        try:
            p.terminate()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
