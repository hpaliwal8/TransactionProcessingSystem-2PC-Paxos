#!/usr/bin/env python3


import csv
import random
import argparse
import sys
from pathlib import Path
from typing import List, Tuple

# Ensure repo root is on sys.path for `config` imports
CURRENT_DIR = Path(__file__).resolve().parent
REPO_ROOT = CURRENT_DIR.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from config.cluster_config import ClusterConfig

ACCOUNT_MIN = 1
ACCOUNT_MAX = 9000


def _zipf_sampler(n: int, skew: float):
    """
    Precompute weights for Zipf-like sampling.
    skew in [0,1]; exponent = 1 + skew*3 (1..4).
    """
    if skew <= 0:
        return None
    exponent = 1.0 + skew * 3.0
    weights = [1.0 / ((i + 1) ** exponent) for i in range(n)]
    total = sum(weights)
    return [w / total for w in weights]


def _sample_account(skew_weights):
    """Sample an account id using optional skew weights."""
    if skew_weights is None:
        return random.randint(ACCOUNT_MIN, ACCOUNT_MAX)
    idx = random.choices(range(ACCOUNT_MAX), weights=skew_weights, k=1)[0]
    return idx + ACCOUNT_MIN


def _pick_receiver(sender_id: int, cross_shard: bool, skew_weights, max_attempts: int = 200):
    sender_cluster = ClusterConfig.get_cluster_for_account(sender_id)

    # Try with skew first
    for _ in range(max_attempts):
        rid = _sample_account(skew_weights)
        if rid == sender_id:
            continue
        recv_cluster = ClusterConfig.get_cluster_for_account(rid)
        if cross_shard and recv_cluster != sender_cluster:
            return rid
        if not cross_shard and recv_cluster == sender_cluster:
            return rid

    # Fallback: direct uniform sampling in the required cluster group
    if cross_shard:
        other_clusters = [c for c in [1, 2, 3] if c != sender_cluster]
        target_cluster = random.choice(other_clusters)
    else:
        target_cluster = sender_cluster

    def _rand_in_cluster(cid: int):
        if cid == 1:
            return random.randint(1, 3000)
        if cid == 2:
            return random.randint(3001, 6000)
        return random.randint(6001, 9000)

    # Ensure receiver != sender
    while True:
        rid = _rand_in_cluster(target_cluster)
        if rid != sender_id:
            return rid


def generate_workload(
    num_transactions: int,
    read_write_pct: float,
    cross_shard_pct: float,
    skew: float,
    seed: int = None,
    amount_range: Tuple[int, int] = (1, 10),
) -> List[str]:
    if seed is not None:
        random.seed(seed)

    read_write_pct = max(0.0, min(1.0, read_write_pct))
    cross_shard_pct = max(0.0, min(1.0, cross_shard_pct))
    skew = max(0.0, min(1.0, skew))

    skew_weights = _zipf_sampler(ACCOUNT_MAX, skew)

    num_rw = int(num_transactions * read_write_pct)
    num_ro = num_transactions - num_rw
    num_cross_rw = int(num_rw * cross_shard_pct)
    num_intra_rw = num_rw - num_cross_rw

    commands: List[str] = []

    # Read-only balance queries
    for _ in range(num_ro):
        acct = _sample_account(skew_weights)
        commands.append(f"({acct})")

    # Intra-shard transfers
    for _ in range(num_intra_rw):
        sender = _sample_account(skew_weights)
        receiver = _pick_receiver(sender, cross_shard=False, skew_weights=skew_weights)
        amount = random.randint(*amount_range)
        commands.append(f"({sender}, {receiver}, {amount})")

    # Cross-shard transfers
    for _ in range(num_cross_rw):
        sender = _sample_account(skew_weights)
        receiver = _pick_receiver(sender, cross_shard=True, skew_weights=skew_weights)
        amount = random.randint(*amount_range)
        commands.append(f"({sender}, {receiver}, {amount})")

    random.shuffle(commands)
    return commands


def write_csv(commands: List[str], output_path: str):
    live_nodes_str = "[n1, n2, n3, n4, n5, n6, n7, n8, n9]"
    with open(output_path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["Set Number", "Transactions", "Live Nodes"])
        first = True
        for cmd in commands:
            if first:
                writer.writerow([1, cmd, live_nodes_str])
                first = False
            else:
                writer.writerow(["", cmd, ""])


def parse_args():
    p = argparse.ArgumentParser(
        description="Generate SmallBank-style workload CSV (Project 3 format)"
    )
    p.add_argument("--transactions", type=int, help="Total transactions to generate")
    p.add_argument("--read-write-pct", type=float, help="Fraction of read-write txns (0-1)")
    p.add_argument("--cross-shard-pct", type=float, help="Fraction of RW txns that are cross-shard (0-1)")
    p.add_argument("--skew", type=float, help="Skew parameter 0 (uniform) to 1 (highly skewed)")
    p.add_argument("--seed", type=int, default=None, help="RNG seed for reproducibility")
    p.add_argument("--output", type=str, help="Output CSV path")
    p.add_argument("--interactive", action="store_true", help="Prompt for parameters instead of CLI args")
    return p.parse_args()


def main():
    args = parse_args()

    def prompt_int(msg, default):
        raw = input(f"{msg} [{default}]: ").strip()
        return int(raw) if raw else default

    def prompt_float(msg, default):
        raw = input(f"{msg} [{default}]: ").strip()
        return float(raw) if raw else default

    def prompt_str(msg, default):
        raw = input(f"{msg} [{default}]: ").strip()
        return raw or default

    if args.interactive or args.transactions is None:
        txns = prompt_int("Total transactions", args.transactions or 200)
        rw_pct = prompt_float("Read-write fraction (0-1)", args.read_write_pct if args.read_write_pct is not None else 0.8)
        cross_pct = prompt_float("Cross-shard fraction of RW (0-1)", args.cross_shard_pct if args.cross_shard_pct is not None else 0.1)
        skew = prompt_float("Skew (0=uniform,1=hot)", args.skew if args.skew is not None else 0.0)
        output_path = prompt_str("Output CSV path", args.output or "benchmark/generated.csv")
        seed = args.seed
    else:
        txns = args.transactions
        rw_pct = args.read_write_pct if args.read_write_pct is not None else 0.8
        cross_pct = args.cross_shard_pct if args.cross_shard_pct is not None else 0.1
        skew = args.skew if args.skew is not None else 0.0
        output_path = args.output or "benchmark/generated.csv"
        seed = args.seed

    commands = generate_workload(
        num_transactions=txns,
        read_write_pct=rw_pct,
        cross_shard_pct=cross_pct,
        skew=skew,
        seed=seed,
    )
    write_csv(commands, output_path)
    print(f"Generated {len(commands)} commands → {output_path}")
    print(
        f"Params: RW%={rw_pct*100:.1f}%, "
        f"Cross-shard% (of RW)={cross_pct*100:.1f}%, Skew={skew}"
    )


if __name__ == "__main__":
    main()
