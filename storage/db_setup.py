"""
Database setup and initialization utilities for PostgreSQL.
Handles database creation, user setup, and cluster-specific configuration.
"""

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
import argparse
import sys


class DatabaseSetup:
    def __init__(self, admin_host: str = "localhost", admin_port: int = 5432,
                 admin_user: str = "postgres", admin_password: str = "postgres"):
        """
        Initialize with admin credentials.

        Args:
            admin_host: PostgreSQL server host
            admin_port: PostgreSQL server port
            admin_user: Admin username (default: postgres)
            admin_password: Admin password
        """
        self.admin_host = admin_host
        self.admin_port = admin_port
        self.admin_user = admin_user
        self.admin_password = admin_password

    def create_database_and_user(self, database: str, user: str, password: str):
        print(f"Creating database '{database}' and user '{user}'...")

        try:
            # Connect to PostgreSQL as admin
            conn = psycopg2.connect(
                host=self.admin_host,
                port=self.admin_port,
                user=self.admin_user,
                password=self.admin_password,
                database='postgres'
            )
            conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            cursor = conn.cursor()

            # Create user if not exists
            cursor.execute(f"""
                DO $$
                BEGIN
                    IF NOT EXISTS (SELECT FROM pg_user WHERE usename = '{user}') THEN
                        CREATE USER {user} WITH PASSWORD '{password}';
                    END IF;
                END
                $$;
            """)
            print(f"  User '{user}' created/verified.")

            # Create database if not exists
            cursor.execute(f"""
                SELECT 1 FROM pg_database WHERE datname = '{database}'
            """)
            exists = cursor.fetchone()

            if not exists:
                cursor.execute(f"CREATE DATABASE {database} OWNER {user}")
                print(f"  Database '{database}' created.")
            else:
                print(f"  Database '{database}' already exists.")

            # Grant privileges
            cursor.execute(f"GRANT ALL PRIVILEGES ON DATABASE {database} TO {user}")
            print(f"  Privileges granted to '{user}'.")

            cursor.close()
            conn.close()

            print(f"Database setup completed successfully!")
            return True

        except psycopg2.Error as e:
            print(f"Error setting up database: {e}")
            return False

    def drop_database(self, database: str):
        print(f"Dropping database '{database}'...")

        try:
            conn = psycopg2.connect(
                host=self.admin_host,
                port=self.admin_port,
                user=self.admin_user,
                password=self.admin_password,
                database='postgres'
            )
            conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            cursor = conn.cursor()

            # Terminate existing connections
            cursor.execute(f"""
                SELECT pg_terminate_backend(pg_stat_activity.pid)
                FROM pg_stat_activity
                WHERE pg_stat_activity.datname = '{database}'
                AND pid <> pg_backend_pid()
            """)

            # Drop database
            cursor.execute(f"DROP DATABASE IF EXISTS {database}")
            print(f"  Database '{database}' dropped.")

            cursor.close()
            conn.close()

            return True

        except psycopg2.Error as e:
            print(f"Error dropping database: {e}")
            return False

    def setup_cluster_databases(self, num_clusters: int = 3, nodes_per_cluster: int = 3):
        print(f"Setting up databases for {num_clusters} clusters with {nodes_per_cluster} nodes each...\n")

        for cluster_id in range(1, num_clusters + 1):
            for node_id in range(1, nodes_per_cluster + 1):
                db_name = f"paxos_c{cluster_id}_n{node_id}"
                user_name = f"paxos_user"
                password = "paxos_pass"

                print(f"Cluster {cluster_id}, Node {node_id}:")
                self.create_database_and_user(db_name, user_name, password)
                print()

    def test_connection(self, database: str, user: str, password: str):
        try:
            conn = psycopg2.connect(
                host=self.admin_host,
                port=self.admin_port,
                database=database,
                user=user,
                password=password
            )
            conn.close()
            print(f"Successfully connected to '{database}'")
            return True
        except psycopg2.Error as e:
            print(f"Failed to connect to '{database}': {e}")
            return False


def reset_all_databases():
    import sys
    import os
    sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

    from config.cluster_config import ClusterConfig

    # Get all database names
    databases = []
    for cluster_id in range(1, ClusterConfig.NUM_CLUSTERS + 1):
        cluster_ports = ClusterConfig.get_cluster_ports(cluster_id)
        for port in cluster_ports:
            numeric_node_id = ClusterConfig.PORT_TO_NODE[port]
            db_name = ClusterConfig.get_database_name(numeric_node_id)
            databases.append(db_name)

    # Connect and reset each database
    for db_name in databases:
        try:
            conn = psycopg2.connect(
                host='localhost',
                port=5432,
                database=db_name,
                user='postgres',
                password='postgres'
            )
            conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
            cursor = conn.cursor()

            # Clear all tables (preserve schema)
            tables = ['accounts', 'paxos_log', 'paxos_state', 'checkpoints', 'locks', 'wal']
            for table in tables:
                cursor.execute(f"TRUNCATE TABLE {table} CASCADE")

            cursor.close()
            conn.close()
            print(f"  Reset database: {db_name}")

        except psycopg2.Error as e:
            print(f"  Warning: Could not reset {db_name}: {e}")

    print("Database reset complete.")


def main():
    parser = argparse.ArgumentParser(description='PostgreSQL database setup for Paxos')

    parser.add_argument('--host', default='localhost', help='PostgreSQL host')
    parser.add_argument('--port', type=int, default=5432, help='PostgreSQL port')
    parser.add_argument('--admin-user', default='postgres', help='Admin username')
    parser.add_argument('--admin-password', default='postgres', help='Admin password')

    subparsers = parser.add_subparsers(dest='command', help='Command to execute')

    # Setup command
    setup_parser = subparsers.add_parser('setup', help='Setup databases for all clusters')
    setup_parser.add_argument('--clusters', type=int, default=3, help='Number of clusters')
    setup_parser.add_argument('--nodes-per-cluster', type=int, default=3,
                            help='Nodes per cluster')

    # Create single database command
    create_parser = subparsers.add_parser('create', help='Create a single database')
    create_parser.add_argument('--database', required=True, help='Database name')
    create_parser.add_argument('--user', default='paxos_user', help='Username')
    create_parser.add_argument('--password', default='paxos_pass', help='Password')

    # Drop database command
    drop_parser = subparsers.add_parser('drop', help='Drop a database')
    drop_parser.add_argument('--database', required=True, help='Database name')

    # Test connection command
    test_parser = subparsers.add_parser('test', help='Test database connection')
    test_parser.add_argument('--database', required=True, help='Database name')
    test_parser.add_argument('--user', default='paxos_user', help='Username')
    test_parser.add_argument('--password', default='paxos_pass', help='Password')

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

    # Initialize database setup
    db_setup = DatabaseSetup(
        admin_host=args.host,
        admin_port=args.port,
        admin_user=args.admin_user,
        admin_password=args.admin_password
    )

    # Execute command
    if args.command == 'setup':
        db_setup.setup_cluster_databases(args.clusters, args.nodes_per_cluster)

    elif args.command == 'create':
        db_setup.create_database_and_user(args.database, args.user, args.password)

    elif args.command == 'drop':
        confirm = input(f"Are you sure you want to drop '{args.database}'? (yes/no): ")
        if confirm.lower() == 'yes':
            db_setup.drop_database(args.database)
        else:
            print("Operation cancelled.")

    elif args.command == 'test':
        db_setup.test_connection(args.database, args.user, args.password)


if __name__ == '__main__':
    main()
