#!/usr/bin/env python3
import subprocess
import time
import os
import shutil
import psycopg2
from config.cluster_config import ClusterConfig


DB_CONFIG = {
    'host': 'localhost',
    'port': 5432,
    'user': 'postgres',
    'password': 'postgres'
}


def kill_all_nodes():
    print("1. Killing all node processes...")
    subprocess.run(["pkill", "-f", "python3 server/node_server.py"],
                   stderr=subprocess.DEVNULL)
    time.sleep(2)
    print("   ✓ All nodes killed")

    # Terminate leftover client sessions on the paxos databases from inside
    # PostgreSQL. Killing backend processes with pkill would make the server
    # go through crash recovery and drop every connection.
    print("   Terminating leftover PostgreSQL connections...")
    try:
        conn = psycopg2.connect(database='postgres', **DB_CONFIG)
        conn.autocommit = True
        cursor = conn.cursor()
        cursor.execute("""
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname LIKE 'paxos_c%' AND pid <> pg_backend_pid()
        """)
        cursor.close()
        conn.close()
        print("   ✓ Leftover PostgreSQL connections terminated")
    except Exception as e:
        print(f"   ⚠ Error terminating PostgreSQL connections: {e}")


def clear_databases():
    """Truncate all tables in all cluster databases."""
    print("\n2. Clearing all databases...")

    for node_id in range(1, 10):  # Nodes 1-9
        db_name = ClusterConfig.get_database_name(node_id)

        try:
            conn = psycopg2.connect(database=db_name, **DB_CONFIG)
            cursor = conn.cursor()

            # Truncate all tables
            cursor.execute("TRUNCATE TABLE accounts CASCADE")
            cursor.execute("TRUNCATE TABLE paxos_log CASCADE")
            cursor.execute("TRUNCATE TABLE paxos_state CASCADE")
            cursor.execute("TRUNCATE TABLE checkpoints CASCADE")
            cursor.execute("TRUNCATE TABLE locks CASCADE")
            cursor.execute("TRUNCATE TABLE wal CASCADE")

            conn.commit()
            cursor.close()
            conn.close()

            print(f"   ✓ Cleared database: {db_name}")

        except Exception as e:
            print(f"   ⚠ Error clearing {db_name}: {e}")


def clear_node_data_dirs():
    """Delete and recreate all node data directories."""
    print("\n3. Clearing node data directories...")

    for port in range(8001, 8010):  # Ports 8001-8009
        data_dir = f"node_data_{port}"
        if os.path.exists(data_dir):
            try:
                shutil.rmtree(data_dir)
                print(f"   ✓ Deleted {data_dir}")
            except Exception as e:
                print(f"   ⚠ Error deleting {data_dir}: {e}")

        # Recreate the directory
        try:
            os.makedirs(data_dir, exist_ok=True)
            print(f"   ✓ Recreated {data_dir}")
        except Exception as e:
            print(f"   ⚠ Error recreating {data_dir}: {e}")


def reinitialize_accounts():
    """Reinitialize all accounts with initial balances."""
    print("\n4. Reinitializing accounts...")

    # Run the initialize_accounts.py script
    result = subprocess.run(
        ["python3", "storage/initialize_accounts.py"],
        capture_output=True,
        text=True
    )

    if result.returncode == 0:
        print("   ✓ Accounts reinitialized")
    else:
        print(f"   ⚠ Error reinitializing accounts:")
        print(result.stderr)


def restart_nodes(ports=None):
    """
    Restart specified nodes (or all 9 nodes if None).

    Returns:
        List of subprocess.Popen process handles
    """
    if ports is None:
        ports = range(8001, 8010)  # All 9 nodes

    print(f"\n5. Starting nodes: {list(ports)}...")

    # Get the directory where this script is located
    script_dir = os.path.dirname(os.path.abspath(__file__))

    processes = []
    for port in ports:
        log_file = f"/tmp/node_{port}.log"
        process = subprocess.Popen(
            ["python3", "server/node_server.py", "--port", str(port)],
            stdout=open(log_file, 'w'),
            stderr=subprocess.STDOUT,
            cwd=script_dir
        )
        processes.append(process)
        print(f"   ✓ Started node {port} (log: {log_file}, PID: {process.pid})")

    print(f"\n   Waiting for nodes to initialize...")
    time.sleep(5)
    print("   ✓ Nodes should be ready")

    return processes


def full_flush(restart=True, ports=None):
    print("=" * 70)
    print("SYSTEM FLUSH - Complete Reset")
    print("=" * 70)

    kill_all_nodes()
    clear_databases()
    clear_node_data_dirs()
    reinitialize_accounts()

    processes = None
    if restart:
        processes = restart_nodes(ports)
    else:
        print("\n5. Skipping node restart (restart=False)")

    print("\n" + "=" * 70)
    print("FLUSH COMPLETE!")
    print("=" * 70)

    return processes


def main():
    """Command-line interface for flush utility."""
    import argparse

    parser = argparse.ArgumentParser(description='FLUSH system between test sets')
    parser.add_argument('--no-restart', action='store_true',
                        help='Skip restarting nodes after flush')
    parser.add_argument('--ports', type=int, nargs='+',
                        help='Specific ports to restart (default: all 9 nodes)')

    args = parser.parse_args()

    full_flush(restart=not args.no_restart, ports=args.ports)


if __name__ == "__main__":
    main()
