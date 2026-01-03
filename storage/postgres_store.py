import psycopg2
from psycopg2 import pool, sql
from psycopg2.extras import execute_values
import json
import threading
from typing import Dict, List, Optional, Tuple, Any

try:
    from .state_store import StateStore
except ImportError:
    from storage.state_store import StateStore


class PostgreSQLStateStore(StateStore):

    def __init__(self, host: str = "localhost", port: int = 5432,
                 database: str = "paxos_db", user: str = "paxos_user",
                 password: str = "paxos_pass", node_id: int = 1,
                 min_connections: int = 1, max_connections: int = 5):
        self.node_id = node_id
        self.lock = threading.Lock()

        # Create connection pool
        try:
            self.connection_pool = psycopg2.pool.ThreadedConnectionPool(
                min_connections,
                max_connections,
                host=host,
                port=port,
                database=database,
                user=user,
                password=password
            )
        except psycopg2.OperationalError as e:
            raise Exception(f"Failed to connect to PostgreSQL: {e}")

        # Initialize schema
        self._initialize_schema()

        # Prepare statements for performance (DISABLED - using parameterized queries instead)
        # self._prepare_statements()

    def _get_connection(self):
        """Get a connection from the pool."""
        return self.connection_pool.getconn()

    def _put_connection(self, conn):
        """Return a connection to the pool."""
        self.connection_pool.putconn(conn)

    def _initialize_schema(self):
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                # Accounts table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS accounts (
                        account_id INTEGER PRIMARY KEY,
                        balance INTEGER NOT NULL DEFAULT 10,
                        version INTEGER NOT NULL DEFAULT 0,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                # Index for fast balance lookups
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_account_balance
                    ON accounts(account_id, balance)
                """)

                # Index for finding modified accounts
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_modified_accounts
                    ON accounts(balance) WHERE balance != 10
                """)

                # Paxos log table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS paxos_log (
                        sequence_number INTEGER PRIMARY KEY,
                        ballot_term INTEGER NOT NULL,
                        ballot_node INTEGER NOT NULL,
                        request_data TEXT NOT NULL,
                        status VARCHAR(20) NOT NULL,
                        phase VARCHAR(1) DEFAULT '',
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                # Index for status-based queries
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_log_status
                    ON paxos_log(status, sequence_number)
                """)

                # Index for phase-based queries (2PC)
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_log_phase
                    ON paxos_log(phase) WHERE phase != ''
                """)

                # Paxos state table (key-value store for node state)
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS paxos_state (
                        key VARCHAR(100) PRIMARY KEY,
                        value TEXT NOT NULL,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                # Checkpoints table
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS checkpoints (
                        sequence_number INTEGER PRIMARY KEY,
                        account_balances JSONB NOT NULL,
                        ballot_term INTEGER NOT NULL,
                        ballot_node INTEGER NOT NULL,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                # Index for finding latest checkpoint
                cursor.execute("""
                    CREATE INDEX IF NOT EXISTS idx_checkpoint_seq
                    ON checkpoints(sequence_number DESC)
                """)

                # Locks table (for distributed locking)
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS locks (
                        account_id INTEGER PRIMARY KEY,
                        transaction_id VARCHAR(100) NOT NULL,
                        locked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                # Write-Ahead Log table (for 2PC rollback)
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS wal (
                        transaction_id VARCHAR(100) PRIMARY KEY,
                        account_ids INTEGER[] NOT NULL,
                        before_state JSONB NOT NULL,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                conn.commit()
        finally:
            self._put_connection(conn)

    def _prepare_statements(self):
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                # Prepare get balance statement
                cursor.execute("""
                    PREPARE get_balance_stmt (INTEGER) AS
                    SELECT balance FROM accounts WHERE account_id = $1
                """)

                # Prepare update balance statement
                cursor.execute("""
                    PREPARE update_balance_stmt (INTEGER, INTEGER) AS
                    UPDATE accounts
                    SET balance = $2, version = version + 1,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE account_id = $1
                """)

                # Prepare transfer statement (atomic)
                cursor.execute("""
                    PREPARE transfer_stmt (INTEGER, INTEGER, INTEGER) AS
                    WITH sender_update AS (
                        UPDATE accounts
                        SET balance = balance - $3, version = version + 1
                        WHERE account_id = $1 AND balance >= $3
                        RETURNING account_id
                    ),
                    receiver_update AS (
                        UPDATE accounts
                        SET balance = balance + $3, version = version + 1
                        WHERE account_id = $2
                        RETURNING account_id
                    )
                    SELECT
                        (SELECT COUNT(*) FROM sender_update) as sender_updated,
                        (SELECT COUNT(*) FROM receiver_update) as receiver_updated
                """)

                conn.commit()
        finally:
            self._put_connection(conn)

    # Account Management Implementation

    def initialize_accounts(self, account_range: Tuple[int, int], initial_balance: int = 10):
        
        start_id, end_id = account_range
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                # Clear existing accounts in range
                cursor.execute(
                    "DELETE FROM accounts WHERE account_id >= %s AND account_id <= %s",
                    (start_id, end_id)
                )

                # Batch insert accounts
                account_data = [(aid, initial_balance) for aid in range(start_id, end_id + 1)]

                execute_values(
                    cursor,
                    "INSERT INTO accounts (account_id, balance) VALUES %s",
                    account_data
                )

                conn.commit()
        finally:
            self._put_connection(conn)

    def create_account(self, account_id: int, initial_balance: int = 10):
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO accounts (account_id, balance)
                    VALUES (%s, %s)
                    ON CONFLICT (account_id) DO NOTHING
                    """,
                    (account_id, initial_balance)
                )
                conn.commit()
        finally:
            self._put_connection(conn)

    def get_balance(self, account_id: int) -> Optional[int]:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT balance FROM accounts WHERE account_id = %s", (account_id,))
                result = cursor.fetchone()
                return result[0] if result else None
        finally:
            self._put_connection(conn)

    def get_balances(self, account_ids: List[int]) -> Dict[int, int]:
        if not account_ids:
            return {}

        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    "SELECT account_id, balance FROM accounts WHERE account_id = ANY(%s)",
                    (account_ids,)
                )
                return {row[0]: row[1] for row in cursor.fetchall()}
        finally:
            self._put_connection(conn)

    def update_balance(self, account_id: int, new_balance: int) -> bool:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    UPDATE accounts
                    SET balance = %s, version = version + 1,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE account_id = %s
                """, (new_balance, account_id))
                conn.commit()
                return cursor.rowcount > 0
        finally:
            self._put_connection(conn)

    def transfer(self, sender_id: int, receiver_id: int, amount: int) -> Tuple[bool, str]:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                # Use parameterized query for atomic transfer
                cursor.execute("""
                    WITH sender_update AS (
                        UPDATE accounts
                        SET balance = balance - %s, version = version + 1
                        WHERE account_id = %s AND balance >= %s
                        RETURNING account_id
                    ),
                    receiver_update AS (
                        UPDATE accounts
                        SET balance = balance + %s, version = version + 1
                        WHERE account_id = %s
                        RETURNING account_id
                    )
                    SELECT
                        (SELECT COUNT(*) FROM sender_update) as sender_updated,
                        (SELECT COUNT(*) FROM receiver_update) as receiver_updated
                """, (amount, sender_id, amount, amount, receiver_id))

                result = cursor.fetchone()
                sender_updated = result[0] if result else 0
                receiver_updated = result[1] if result else 0

                if sender_updated == 0:
                    conn.rollback()
                    return False, "Insufficient balance or sender not found"

                if receiver_updated == 0:
                    conn.rollback()
                    return False, "Receiver not found"

                conn.commit()
                return True, "Success"
        except Exception as e:
            conn.rollback()
            return False, f"Transfer failed: {str(e)}"
        finally:
            self._put_connection(conn)

    def get_all_modified_balances(self) -> Dict[int, int]:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT account_id, balance
                    FROM accounts
                    WHERE balance != 10
                    ORDER BY account_id
                """)
                return {row[0]: row[1] for row in cursor.fetchall()}
        finally:
            self._put_connection(conn)

    # Paxos State Management Implementation

    def save_paxos_state(self, state: Dict[str, Any]) -> bool:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                for key, value in state.items():
                    # Convert value to JSON string
                    value_str = json.dumps(value) if not isinstance(value, str) else value

                    cursor.execute("""
                        INSERT INTO paxos_state (key, value)
                        VALUES (%s, %s)
                        ON CONFLICT (key)
                        DO UPDATE SET value = EXCLUDED.value,
                                     updated_at = CURRENT_TIMESTAMP
                    """, (key, value_str))

                conn.commit()
                return True
        except Exception as e:
            conn.rollback()
            print(f"Error saving Paxos state: {e}")
            return False
        finally:
            self._put_connection(conn)

    def load_paxos_state(self) -> Optional[Dict[str, Any]]:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("SELECT key, value FROM paxos_state")
                rows = cursor.fetchall()

                if not rows:
                    return None

                state = {}
                for key, value_str in rows:
                    try:
                        state[key] = json.loads(value_str)
                    except json.JSONDecodeError:
                        state[key] = value_str

                return state
        finally:
            self._put_connection(conn)

    def save_log_entry(self, sequence_number: int, ballot_term: int, ballot_node: int,
                      request_data: str, status: str, phase: str = "") -> bool:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO paxos_log
                    (sequence_number, ballot_term, ballot_node, request_data, status, phase)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (sequence_number)
                    DO UPDATE SET
                        ballot_term = EXCLUDED.ballot_term,
                        ballot_node = EXCLUDED.ballot_node,
                        request_data = EXCLUDED.request_data,
                        status = EXCLUDED.status,
                        phase = EXCLUDED.phase
                """, (sequence_number, ballot_term, ballot_node, request_data, status, phase))

                conn.commit()
                return True
        except Exception as e:
            conn.rollback()
            print(f"Error saving log entry: {e}")
            return False
        finally:
            self._put_connection(conn)

    def get_log_entry(self, sequence_number: int) -> Optional[Dict[str, Any]]:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT sequence_number, ballot_term, ballot_node,
                           request_data, status, phase
                    FROM paxos_log
                    WHERE sequence_number = %s
                """, (sequence_number,))

                row = cursor.fetchone()
                if not row:
                    return None

                return {
                    'sequence_number': row[0],
                    'ballot_term': row[1],
                    'ballot_node': row[2],
                    'request_data': row[3],
                    'status': row[4],
                    'phase': row[5]
                }
        finally:
            self._put_connection(conn)

    def get_log_entries_range(self, start_seq: int, end_seq: int) -> List[Dict[str, Any]]:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT sequence_number, ballot_term, ballot_node,
                           request_data, status, phase
                    FROM paxos_log
                    WHERE sequence_number >= %s AND sequence_number <= %s
                    ORDER BY sequence_number
                """, (start_seq, end_seq))

                return [
                    {
                        'sequence_number': row[0],
                        'ballot_term': row[1],
                        'ballot_node': row[2],
                        'request_data': row[3],
                        'status': row[4],
                        'phase': row[5]
                    }
                    for row in cursor.fetchall()
                ]
        finally:
            self._put_connection(conn)

    def get_all_log_entries(self) -> List[Dict[str, Any]]:
        """
        Get all log entries (for debugging).
        """
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT sequence_number, ballot_term, ballot_node,
                           request_data, status, phase
                    FROM paxos_log
                    ORDER BY sequence_number
                """)

                return [
                    {
                        'sequence_number': row[0],
                        'ballot_term': row[1],
                        'ballot_node': row[2],
                        'request_data': row[3],
                        'status': row[4],
                        'phase': row[5]
                    }
                    for row in cursor.fetchall()
                ]
        finally:
            self._put_connection(conn)

    # Checkpoint Management Implementation

    def save_checkpoint(self, sequence_number: int, account_balances: Dict[int, int],
                       ballot_term: int, ballot_node: int) -> bool:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                # Convert account_balances to JSONB
                balances_json = json.dumps(account_balances)

                cursor.execute("""
                    INSERT INTO checkpoints
                    (sequence_number, account_balances, ballot_term, ballot_node)
                    VALUES (%s, %s::jsonb, %s, %s)
                    ON CONFLICT (sequence_number)
                    DO UPDATE SET
                        account_balances = EXCLUDED.account_balances,
                        ballot_term = EXCLUDED.ballot_term,
                        ballot_node = EXCLUDED.ballot_node
                """, (sequence_number, balances_json, ballot_term, ballot_node))

                conn.commit()
                return True
        except Exception as e:
            conn.rollback()
            print(f"Error saving checkpoint: {e}")
            return False
        finally:
            self._put_connection(conn)

    def get_latest_checkpoint(self) -> Optional[Dict[str, Any]]:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT sequence_number, account_balances, ballot_term, ballot_node
                    FROM checkpoints
                    ORDER BY sequence_number DESC
                    LIMIT 1
                """)

                row = cursor.fetchone()
                if not row:
                    return None

                return {
                    'sequence_number': row[0],
                    'account_balances': row[1],  # Already parsed from JSONB
                    'ballot_term': row[2],
                    'ballot_node': row[3]
                }
        finally:
            self._put_connection(conn)

    # 2PC Support Methods

    def prepare_transaction(self, transaction_id: str, sender_id: int,
                          receiver_id: int, amount: int) -> Tuple[bool, str]:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                # Start transaction
                cursor.execute("BEGIN")

                # Determine which account belongs to this cluster
                # (This will be called differently on coordinator vs participant)

                # For coordinator: deduct from sender
                # For participant: add to receiver

                # This is a simplified version - actual implementation
                # will be in the 2PC coordinator/participant logic

                # Prepare the transaction
                cursor.execute(f"PREPARE TRANSACTION '{transaction_id}'")

                return True, "Prepared"
        except Exception as e:
            try:
                conn.rollback()
            except:
                pass
            return False, f"Prepare failed: {str(e)}"
        finally:
            self._put_connection(conn)

    def commit_prepared_transaction(self, transaction_id: str) -> bool:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"COMMIT PREPARED '{transaction_id}'")
                return True
        except Exception as e:
            print(f"Error committing prepared transaction: {e}")
            return False
        finally:
            self._put_connection(conn)

    def rollback_prepared_transaction(self, transaction_id: str) -> bool:
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(f"ROLLBACK PREPARED '{transaction_id}'")
                return True
        except Exception as e:
            print(f"Error rolling back prepared transaction: {e}")
            return False
        finally:
            self._put_connection(conn)

    # System Management Implementation

    def clear_all_data(self):
        conn = self._get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("TRUNCATE TABLE accounts CASCADE")
                cursor.execute("TRUNCATE TABLE paxos_log CASCADE")
                cursor.execute("TRUNCATE TABLE paxos_state CASCADE")
                cursor.execute("TRUNCATE TABLE checkpoints CASCADE")
                cursor.execute("TRUNCATE TABLE locks CASCADE")
                cursor.execute("TRUNCATE TABLE wal CASCADE")
                conn.commit()
        finally:
            self._put_connection(conn)

    def close(self):
        """
        Close all connections in the pool.
        """
        if self.connection_pool:
            self.connection_pool.closeall()
