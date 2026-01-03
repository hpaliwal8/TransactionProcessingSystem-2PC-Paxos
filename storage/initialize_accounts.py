#!/usr/bin/env python3

import psycopg2
from psycopg2.extras import execute_values
import argparse
import sys
import os

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.cluster_config import ClusterConfig


# Default cluster configuration (used for range info and database names)
CLUSTERS = {
    1: {
        'databases': ['paxos_c1_n1', 'paxos_c1_n2', 'paxos_c1_n3'],
        'account_range': (1, 3000),
        'description': 'Cluster 1'
    },
    2: {
        'databases': ['paxos_c2_n1', 'paxos_c2_n2', 'paxos_c2_n3'],
        'account_range': (3001, 6000),
        'description': 'Cluster 2'
    },
    3: {
        'databases': ['paxos_c3_n1', 'paxos_c3_n2', 'paxos_c3_n3'],
        'account_range': (6001, 9000),
        'description': 'Cluster 3'
    }
}

DB_CONFIG = {
    'host': 'localhost',
    'port': 5432,
    'user': 'paxos_user',
    'password': 'paxos_pass'
}


def initialize_accounts(initial_balance=10, clear_existing=False):
    print("=" * 80)
    print("INITIALIZING ACCOUNTS (RESPECTING CUSTOM SHARD MAPPING)")
    print("=" * 80)

    # Force reload of custom mapping from file
    ClusterConfig._MAPPING_FILE_MTIME = 0
    ClusterConfig.load_custom_mapping()

    has_custom_mapping = bool(ClusterConfig._CUSTOM_MAPPING)
    if has_custom_mapping:
        print(f"  Using custom shard mapping with {len(ClusterConfig._CUSTOM_MAPPING)} overrides")
    else:
        print("  Using default range-based partitioning")

    # Group all accounts by their ACTUAL cluster (respects custom mapping)
    cluster_accounts = {1: [], 2: [], 3: []}
    for account_id in range(1, 9001):  # Accounts 1-9000
        cluster_id = ClusterConfig.get_cluster_for_account(account_id)
        cluster_accounts[cluster_id].append(account_id)

    total_accounts = 0
    total_balance = 0

    for cluster_id, account_ids in cluster_accounts.items():
        config = CLUSTERS[cluster_id]
        num_accounts = len(account_ids)

        if num_accounts == 0:
            continue

        print(f"\n{config['description']}:")
        print(f"  Accounts: {num_accounts:,}")
        print(f"  Initial balance: ${initial_balance}")

        # Create account data for this cluster
        account_data = [(aid, initial_balance) for aid in account_ids]

        for db_name in config['databases']:
            try:
                conn = psycopg2.connect(database=db_name, **DB_CONFIG)
                conn.autocommit = True
                cur = conn.cursor()

                # Clear existing accounts if requested
                if clear_existing:
                    cur.execute('TRUNCATE TABLE accounts CASCADE')
                    print(f"    Cleared existing accounts in {db_name}")

                # Batch insert all accounts
                execute_values(
                    cur,
                    """
                    INSERT INTO accounts (account_id, balance)
                    VALUES %s
                    ON CONFLICT (account_id) DO UPDATE
                    SET balance = EXCLUDED.balance, version = 1
                    """,
                    account_data,
                    page_size=1000
                )

                # Verify
                cur.execute('SELECT COUNT(*) FROM accounts')
                count = cur.fetchone()[0]

                cur.close()
                conn.close()

                print(f"    ✓ {db_name}: {count:,} accounts")

            except Exception as e:
                print(f"    ✗ {db_name}: Error - {e}")
                return False

        total_accounts += num_accounts
        total_balance += num_accounts * initial_balance

    print("\n" + "=" * 80)
    print("SUMMARY")
    print("=" * 80)
    print(f"  Total accounts: {total_accounts:,}")
    print(f"  Total balance: ${total_balance:,}")
    print(f"  Average balance: ${initial_balance}")
    if has_custom_mapping:
        print(f"  Custom mapping applied: {len(ClusterConfig._CUSTOM_MAPPING)} account overrides")
    print("=" * 80)

    return True


def verify_initialization():
    """Verify that accounts are properly initialized (respects custom mapping)."""
    print("\n" + "=" * 80)
    print("VERIFICATION")
    print("=" * 80)

    # Force reload of custom mapping from file
    ClusterConfig._MAPPING_FILE_MTIME = 0
    ClusterConfig.load_custom_mapping()

    has_custom_mapping = bool(ClusterConfig._CUSTOM_MAPPING)
    if has_custom_mapping:
        print(f"  Custom mapping active: {len(ClusterConfig._CUSTOM_MAPPING)} overrides")

    # Calculate expected accounts per cluster (respects custom mapping)
    expected_counts = {1: 0, 2: 0, 3: 0}
    for account_id in range(1, 9001):
        cluster_id = ClusterConfig.get_cluster_for_account(account_id)
        expected_counts[cluster_id] += 1

    all_correct = True

    for cluster_id, config in CLUSTERS.items():
        db_name = config['databases'][0]  # Check first replica
        expected_count = expected_counts[cluster_id]

        try:
            conn = psycopg2.connect(database=db_name, **DB_CONFIG)
            cur = conn.cursor()

            # Get account statistics
            cur.execute("""
                SELECT
                    MIN(account_id::integer) as min_id,
                    MAX(account_id::integer) as max_id,
                    COUNT(*) as count,
                    SUM(balance) as total_balance,
                    AVG(balance) as avg_balance
                FROM accounts
            """)

            min_id, max_id, count, total_balance, avg_balance = cur.fetchone()

            cur.close()
            conn.close()

            print(f"\n{config['description']} ({db_name}):")
            if count and count > 0:
                print(f"  Account range: {min_id:,} - {max_id:,}")
                print(f"  Total accounts: {count:,} (expected: {expected_count:,})")
                print(f"  Total balance: ${total_balance:,.0f}")
                print(f"  Average balance: ${avg_balance:.1f}")

                # Verify correctness
                if count != expected_count:
                    print(f"  ⚠️  WARNING: Account count mismatch!")
                    all_correct = False
                else:
                    print(f"  ✓ Correct")
            else:
                print(f"  No accounts (expected: {expected_count:,})")
                if expected_count > 0:
                    all_correct = False

        except Exception as e:
            print(f"\n{config['description']}: ✗ Error - {e}")
            all_correct = False

    print("\n" + "=" * 80)
    if all_correct:
        print("✅ All accounts properly initialized!")
    else:
        print("⚠️  Some issues detected. Please review above.")
    print("=" * 80)

    return all_correct


def main():
    parser = argparse.ArgumentParser(
        description='Initialize accounts in cluster ranges',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Initialize with default balance of $10
  python3 initialize_accounts.py

  # Initialize with custom balance
  python3 initialize_accounts.py --balance 100

  # Clear and reinitialize
  python3 initialize_accounts.py --clear

  # Just verify current state
  python3 initialize_accounts.py --verify-only
        """
    )

    parser.add_argument(
        '--balance',
        type=int,
        default=10,
        help='Initial balance for all accounts (default: 10)'
    )

    parser.add_argument(
        '--clear',
        action='store_true',
        help='Clear existing accounts before initializing'
    )

    parser.add_argument(
        '--verify-only',
        action='store_true',
        help='Only verify initialization, do not modify data'
    )

    args = parser.parse_args()

    if args.verify_only:
        success = verify_initialization()
    else:
        success = initialize_accounts(
            initial_balance=args.balance,
            clear_existing=args.clear
        )

        if success:
            verify_initialization()

    sys.exit(0 if success else 1)


if __name__ == '__main__':
    main()
