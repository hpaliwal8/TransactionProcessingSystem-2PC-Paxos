#!/usr/bin/env python3
"""
Database Query Utility - PrintBalance and printDB implementations
Queries PostgreSQL database directly for account balances.
"""

import psycopg2
import sys
import os
import json
import glob
from typing import Tuple, Optional
from config.cluster_config import ClusterConfig


# Database connection parameters
DB_CONFIG_BASE = {
    'host': 'localhost',
    'port': 5432,
    'user': 'postgres',
    'password': 'postgres'
}


def get_database_for_account(account_id):
    """Get the correct database name for an account ID."""
    cluster_id = ClusterConfig.get_cluster_for_account(int(account_id))
    # Return cluster_id and list of node databases to try
    return cluster_id, [f'paxos_c{cluster_id}_n{i}' for i in [1, 2, 3]]


def check_if_locked(account_id: str) -> Tuple[bool, Optional[str]]:
    """
    Check if an account is currently locked by scanning all node lock files.

    Args:
        account_id: Account ID to check (as string)

    Returns:
        Tuple of (is_locked: bool, transaction_id: Optional[str])
    """
    # Find all node_data_* directories with locks.json files
    lock_files = glob.glob("node_data_*/locks.json")

    for lock_file in lock_files:
        try:
            if os.path.exists(lock_file):
                with open(lock_file, 'r') as f:
                    locks = json.load(f)

                    # Check if this account is locked
                    # locks format: {"account_id": "transaction_id", ...}
                    if account_id in locks:
                        return True, locks[account_id]
        except Exception as e:
            # Ignore errors reading individual lock files
            continue

    return False, None


def print_balance(account_id):
    """
    PrintBalance(account_id) - Query and print balance of a single account.
    Automatically queries the correct cluster database based on account ID.
    Checks if account is locked before querying to prevent dirty reads.
    Tries all nodes in the cluster (n1, n2, n3) for fault tolerance.
    """
    # Check if account is locked
    is_locked, txn_id = check_if_locked(str(account_id))
    if is_locked:
        cluster_id = ClusterConfig.get_cluster_for_account(int(account_id))
        print(f"Account {account_id} (Cluster {cluster_id}): LOCKED (transaction {txn_id} in progress)")
        return None

    # Determine which databases to query based on account ID
    cluster_id, databases = get_database_for_account(account_id)

    # Try each node in the cluster until we find the account
    for database in databases:
        conn = None
        try:
            db_config = {**DB_CONFIG_BASE, 'database': database}
            conn = psycopg2.connect(**db_config)
            cursor = conn.cursor()

            # Query the account balance
            cursor.execute(
                "SELECT balance FROM accounts WHERE account_id = %s",
                (str(account_id),)
            )
            result = cursor.fetchone()

            if result:
                balance = result[0]
                print(f"Account {account_id} (Cluster {cluster_id}): Balance = {balance}")
                return balance
        except Exception:
            pass  # Try next node
        finally:
            if conn:
                cursor.close()
                conn.close()

    # Not found in any node
    print(f"Account {account_id}: NOT FOUND")
    return None


def get_balance_from_node(cluster_id: int, node_id: int, account_id: int):
    """
    Return balance for account_id from a specific node's database (nX of cluster).
    Maps global node_id (1-9) to cluster-local index (1-3).
    """
    # Map global node id to cluster-local index (1-3)
    local_idx = ((int(node_id) - 1) % 3) + 1
    db_name = f"paxos_c{cluster_id}_n{local_idx}"
    conn = None
    try:
        db_config = {**DB_CONFIG_BASE, 'database': db_name}
        conn = psycopg2.connect(**db_config)
        cursor = conn.cursor()
        cursor.execute("SELECT balance FROM accounts WHERE account_id = %s", (str(account_id),))
        result = cursor.fetchone()
        # If account doesn't exist, return None so caller can print "-"
        return result[0] if result else None
    except Exception as e:
        # Surface errors to caller; they handle formatting
        print(f"Error querying node n{node_id} (db={db_name}) for account {account_id}: {e}")
        return None
    finally:
        if conn:
            cursor.close()
            conn.close()


def print_db():
    """
    printDB() - Dump entire database of all account balances across all clusters.
    """
    all_results = []

    print("=" * 70)
    print("DATABASE DUMP - All Account Balances (All Clusters)")
    print("=" * 70)

    # Query each cluster database
    for cluster_id in range(1, 4):  # Clusters 1, 2, 3
        database = f'paxos_c{cluster_id}_n1'
        db_config = {**DB_CONFIG_BASE, 'database': database}

        conn = None
        try:
            conn = psycopg2.connect(**db_config)
            cursor = conn.cursor()

            # Query all accounts in this cluster
            cursor.execute(
                "SELECT account_id, balance FROM accounts ORDER BY account_id"
            )
            results = cursor.fetchall()
            all_results.extend(results)

            if results:
                print(f"\nCluster {cluster_id} ({len(results)} accounts):")
                for account_id, balance in results[:10]:  # Show first 10
                    print(f"  Account {account_id:>6}: Balance = {balance:>6}")
                if len(results) > 10:
                    print(f"  ... and {len(results) - 10} more accounts")

        except Exception as e:
            print(f"Error querying Cluster {cluster_id}: {e}")
        finally:
            if conn:
                cursor.close()
                conn.close()

    # Sort all results by account_id
    all_results.sort(key=lambda x: int(x[0]))

    print(f"\nTotal Accounts Across All Clusters: {len(all_results)}")
    print("=" * 70)
    return all_results


def main():
    if len(sys.argv) < 2:
        print("Usage:")
        print("  python3 query_db.py printDB              - Dump all accounts")
        print("  python3 query_db.py printBalance <id>    - Query single account")
        sys.exit(1)

    command = sys.argv[1].lower()

    if command == 'printdb':
        print_db()

    elif command == 'printbalance':
        if len(sys.argv) < 3:
            print("Error: printBalance requires account_id")
            print("Usage: python3 query_db.py printBalance <account_id>")
            sys.exit(1)

        account_id = sys.argv[2]
        print_balance(account_id)

    else:
        print(f"Unknown command: {command}")
        print("Valid commands: printDB, printBalance")
        sys.exit(1)


if __name__ == "__main__":
    main()
