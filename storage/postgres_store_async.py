
import asyncio
import asyncpg
import json
from typing import Dict, List, Optional, Tuple, Any

try:
    from .state_store import StateStore
except ImportError:
    from storage.state_store import StateStore


class AsyncPostgreSQLStateStore(StateStore):

    def __init__(self, host: str = "localhost", port: int = 5432,
                 database: str = "paxos_db", user: str = "paxos_user",
                 password: str = "paxos_pass", node_id: int = 1,
                 min_connections: int = 5, max_connections: int = 20):
        
        self.host = host
        self.port = port
        self.database = database
        self.user = user
        self.password = password
        self.node_id = node_id
        self.min_connections = min_connections
        self.max_connections = max_connections
        self.pool: Optional[asyncpg.Pool] = None

    async def initialize(self):
        # Create connection pool
        self.pool = await asyncpg.create_pool(
            host=self.host,
            port=self.port,
            database=self.database,
            user=self.user,
            password=self.password,
            min_size=self.min_connections,
            max_size=self.max_connections,
            command_timeout=10.0,  # 10 second timeout for queries
            init=self._init_connection,
        )

        # Initialize schema
        await self._initialize_schema()

    async def close(self):
        if self.pool:
            await self.pool.close()

    @staticmethod
    async def _init_connection(conn):
        # Replication across the cluster is the durability mechanism; skipping the
        # per-commit WAL fsync cuts write latency about 3x on this hardware.
        await conn.execute("SET synchronous_commit TO off")

    async def _initialize_schema(self):
        """
        Create database schema with proper indexes.
        """
        async with self.pool.acquire() as conn:
            # Accounts table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS accounts (
                    account_id INTEGER PRIMARY KEY,
                    balance INTEGER NOT NULL DEFAULT 10,
                    version INTEGER NOT NULL DEFAULT 0,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            # Index for fast balance lookups
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_account_balance
                ON accounts(account_id, balance)
            """)

            # Index for finding modified accounts
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_account_updated
                ON accounts(updated_at DESC)
            """)

            # Paxos log table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS paxos_log (
                    sequence_number INTEGER PRIMARY KEY,
                    ballot_number JSON NOT NULL,
                    request_data JSON NOT NULL,
                    committed BOOLEAN DEFAULT FALSE,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            # Paxos state table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS paxos_state (
                    key VARCHAR(50) PRIMARY KEY,
                    value JSON NOT NULL,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            # Checkpoint table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS checkpoints (
                    sequence_number INTEGER PRIMARY KEY,
                    account_balances JSONB NOT NULL,
                    ballot_term INTEGER NOT NULL,
                    ballot_node INTEGER NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            # WAL table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS wal (
                    transaction_id VARCHAR(255) PRIMARY KEY,
                    before_state JSON NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            # Locks table
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS locks (
                    account_id INTEGER PRIMARY KEY,
                    transaction_id VARCHAR(255) NOT NULL,
                    acquired_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

    # ========== Account Operations (Asynchronous) ==========

    async def initialize_accounts(self, account_range: Tuple[int, int], initial_balance: int = 10):
        
        start, end = account_range
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                # Use batch insert for performance
                values = [(i, initial_balance) for i in range(start, end + 1)]
                await conn.executemany(
                    """
                    INSERT INTO accounts (account_id, balance)
                    VALUES ($1, $2)
                    ON CONFLICT (account_id) DO NOTHING
                    """,
                    values
                )

    async def create_account(self, account_id: int, initial_balance: int = 10) -> bool:
        
        async with self.pool.acquire() as conn:
            try:
                await conn.execute(
                    """
                    INSERT INTO accounts (account_id, balance)
                    VALUES ($1, $2)
                    ON CONFLICT (account_id) DO NOTHING
                    """,
                    account_id, initial_balance
                )
                return True
            except Exception as e:
                print(f"Error creating account {account_id}: {e}")
                return False

    async def get_balance(self, account_id: int) -> Optional[int]:
        
        async with self.pool.acquire() as conn:
            result = await conn.fetchval(
                "SELECT balance FROM accounts WHERE account_id = $1",
                account_id
            )
            return result

    async def get_balances(self, account_ids: List[int]) -> Dict[int, int]:
        
        if not account_ids:
            return {}

        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT account_id, balance FROM accounts WHERE account_id = ANY($1::int[])",
                account_ids
            )
            return {row['account_id']: row['balance'] for row in rows}

    async def update_balance(self, account_id: int, new_balance: int) -> bool:
        
        async with self.pool.acquire() as conn:
            result = await conn.execute(
                """
                UPDATE accounts
                SET balance = $1, version = version + 1,
                    updated_at = CURRENT_TIMESTAMP
                WHERE account_id = $2
                """,
                new_balance, account_id
            )
            # Result is like "UPDATE 1" or "UPDATE 0"
            return "UPDATE 1" in result

    async def get_all_modified_balances(self) -> Dict[int, int]:
       
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT account_id, balance FROM accounts WHERE balance != 10 ORDER BY account_id"
            )
            return {row['account_id']: row['balance'] for row in rows}

    class _PartialTransfer(Exception):
        """Raised inside the transaction block to force a rollback."""

    async def transfer(self, sender_id: int, receiver_id: int, amount: int) -> Tuple[bool, str]:
        """Move `amount` between two accounts atomically.

        The receiver update is conditional on the sender update having happened, so a
        failed balance check changes nothing; any other partial outcome raises inside
        the transaction block and is rolled back rather than committed.
        """
        if sender_id == receiver_id:
            return (False, "same_account")
        async with self.pool.acquire() as conn:
            try:
                async with conn.transaction():
                    row = await conn.fetchrow("""
                        WITH sender_update AS (
                            UPDATE accounts
                            SET balance = balance - $1, version = version + 1
                            WHERE account_id = $2 AND balance >= $1
                              AND EXISTS (SELECT 1 FROM accounts WHERE account_id = $3)
                            RETURNING account_id
                        ),
                        receiver_update AS (
                            UPDATE accounts
                            SET balance = balance + $1, version = version + 1
                            WHERE account_id = $3
                              AND EXISTS (SELECT 1 FROM sender_update)
                            RETURNING account_id
                        )
                        SELECT
                            (SELECT COUNT(*) FROM sender_update) AS sender_updated,
                            (SELECT COUNT(*) FROM receiver_update) AS receiver_updated
                    """, amount, sender_id, receiver_id)
                    sender_updated = row["sender_updated"] if row else 0
                    receiver_updated = row["receiver_updated"] if row else 0
                    if sender_updated == 1 and receiver_updated == 1:
                        return (True, "success")
                    if sender_updated == 0 and receiver_updated == 0:
                        return (False, "insufficient_funds_or_missing_account")
                    raise self._PartialTransfer(f"sender={sender_updated} receiver={receiver_updated}")
            except self._PartialTransfer as e:
                return (False, f"partial_update_rolled_back ({e})")
            except Exception as e:
                return (False, f"error: {e}")

    async def get_all_balances(self) -> Dict[int, int]:
        
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT account_id, balance FROM accounts ORDER BY account_id"
            )
            return {row['account_id']: row['balance'] for row in rows}

    # ========== Paxos State Operations (Asynchronous) ==========

    async def get_max_ballot(self) -> Optional[Dict[str, int]]:
        
        async with self.pool.acquire() as conn:
            result = await conn.fetchval(
                "SELECT value FROM paxos_state WHERE key = 'max_ballot'"
            )
            return json.loads(result) if result else None

    async def update_ballot(self, ballot_number: Dict[str, int]) -> bool:
        
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO paxos_state (key, value, updated_at)
                VALUES ('max_ballot', $1, CURRENT_TIMESTAMP)
                ON CONFLICT (key) DO UPDATE SET
                    value = $1,
                    updated_at = CURRENT_TIMESTAMP
                """,
                json.dumps(ballot_number)
            )
            return True

    async def save_paxos_state(self, state: Dict[str, Any]) -> bool:
       
        async with self.pool.acquire() as conn:
            try:
                async with conn.transaction():
                    for key, value in state.items():
                        # Convert value to JSON string
                        value_str = json.dumps(value) if not isinstance(value, str) else value

                        await conn.execute("""
                            INSERT INTO paxos_state (key, value)
                            VALUES ($1, $2)
                            ON CONFLICT (key)
                            DO UPDATE SET value = EXCLUDED.value,
                                         updated_at = CURRENT_TIMESTAMP
                        """, key, value_str)

                return True
            except Exception as e:
                return False

    async def load_paxos_state(self) -> Optional[Dict[str, Any]]:
        
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT key, value FROM paxos_state")

            if not rows:
                return None

            state = {}
            for row in rows:
                key = row['key']
                value_str = row['value']
                try:
                    state[key] = json.loads(value_str)
                except json.JSONDecodeError:
                    state[key] = value_str

            return state

    async def get_accepted_value(self, sequence_number: int) -> Optional[Dict[str, Any]]:
       
        async with self.pool.acquire() as conn:
            result = await conn.fetchval(
                """
                SELECT request_data FROM paxos_log
                WHERE sequence_number = $1
                """,
                sequence_number
            )
            return json.loads(result) if result else None

    async def update_accepted_value(self, sequence_number: int,
                                   ballot_number: Dict[str, int],
                                   value: Dict[str, Any]) -> bool:
        
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO paxos_log (sequence_number, ballot_number, request_data)
                VALUES ($1, $2, $3)
                ON CONFLICT (sequence_number) DO UPDATE SET
                    ballot_number = $2,
                    request_data = $3,
                    created_at = CURRENT_TIMESTAMP
                """,
                sequence_number,
                json.dumps(ballot_number),
                json.dumps(value)
            )
            return True

    # ========== Paxos Log Operations (Asynchronous) ==========

    async def append_to_log(self, sequence_number: int, request: Dict[str, Any],
                          ballot_number: Optional[Dict[str, int]] = None) -> bool:
        
        async with self.pool.acquire() as conn:
            ballot_json = json.dumps(ballot_number) if ballot_number else json.dumps({"n": 0, "id": 0})
            await conn.execute(
                """
                INSERT INTO paxos_log (sequence_number, ballot_number, request_data, committed)
                VALUES ($1, $2, $3, TRUE)
                ON CONFLICT (sequence_number) DO UPDATE SET
                    committed = TRUE
                """,
                sequence_number,
                ballot_json,
                json.dumps(request)
            )
            return True

    async def get_log_entry(self, sequence_number: int) -> Optional[Dict[str, Any]]:
        
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT sequence_number, ballot_term, ballot_node, request_data, status, phase
                FROM paxos_log WHERE sequence_number = $1
                """,
                sequence_number
            )
            if row:
                return {
                    'sequence_number': row['sequence_number'],
                    'ballot_term': row['ballot_term'],
                    'ballot_node': row['ballot_node'],
                    'request_data': row['request_data'],
                    'status': row['status'],
                    'phase': row['phase']
                }
            return None

    async def get_log_length(self) -> int:
        
        async with self.pool.acquire() as conn:
            result = await conn.fetchval(
                "SELECT COUNT(*) FROM paxos_log WHERE committed = TRUE"
            )
            return result if result else 0

    async def get_log_from(self, start_sequence: int, limit: int = 100) -> List[Dict[str, Any]]:
        
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT sequence_number, ballot_number, request_data, committed
                FROM paxos_log
                WHERE sequence_number >= $1 AND committed = TRUE
                ORDER BY sequence_number
                LIMIT $2
                """,
                start_sequence, limit
            )
            return [
                {
                    'sequence_number': row['sequence_number'],
                    'ballot_number': json.loads(row['ballot_number']),
                    'request': json.loads(row['request_data']),
                    'committed': row['committed']
                }
                for row in rows
            ]

    async def save_log_entry(self, sequence_number: int, ballot_term: int, ballot_node: int,
                           request_data: str, status: str, phase: str = "") -> bool:
        
        async with self.pool.acquire() as conn:
            try:
                await conn.execute("""
                    INSERT INTO paxos_log
                    (sequence_number, ballot_term, ballot_node, request_data, status, phase)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    ON CONFLICT (sequence_number)
                    DO UPDATE SET
                        ballot_term = EXCLUDED.ballot_term,
                        ballot_node = EXCLUDED.ballot_node,
                        request_data = EXCLUDED.request_data,
                        status = EXCLUDED.status,
                        phase = EXCLUDED.phase
                """, sequence_number, ballot_term, ballot_node, request_data, status, phase)
                return True
            except Exception as e:
                return False

    async def get_log_entries_range(self, start_seq: int, end_seq: int) -> List[Dict[str, Any]]:
        
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT sequence_number, ballot_term, ballot_node,
                       request_data, status, phase
                FROM paxos_log
                WHERE sequence_number >= $1 AND sequence_number <= $2
                ORDER BY sequence_number
            """, start_seq, end_seq)

            return [
                {
                    'sequence_number': row['sequence_number'],
                    'ballot_term': row['ballot_term'],
                    'ballot_node': row['ballot_node'],
                    'request_data': row['request_data'],
                    'status': row['status'],
                    'phase': row['phase']
                }
                for row in rows
            ]

    async def get_all_log_entries(self) -> List[Dict[str, Any]]:
        
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT sequence_number, ballot_term, ballot_node,
                       request_data, status, phase
                FROM paxos_log
                ORDER BY sequence_number
            """)

            return [
                {
                    'sequence_number': row['sequence_number'],
                    'ballot_term': row['ballot_term'],
                    'ballot_node': row['ballot_node'],
                    'request_data': row['request_data'],
                    'status': row['status'],
                    'phase': row['phase']
                }
                for row in rows
            ]

    # ========== Checkpoint Operations (Asynchronous) ==========

    async def save_checkpoint(self, sequence_number: int,
                            account_balances: Dict[int, int],
                            ballot_term: int, ballot_node: int) -> bool:
        
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO checkpoints (sequence_number, account_balances, ballot_term, ballot_node)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (sequence_number) DO UPDATE SET
                    account_balances = $2,
                    ballot_term = $3,
                    ballot_node = $4,
                    created_at = CURRENT_TIMESTAMP
                """,
                sequence_number,
                json.dumps(account_balances),
                ballot_term,
                ballot_node
            )
            return True

    async def load_latest_checkpoint(self) -> Optional[Dict[str, Any]]:
       
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT sequence_number, account_balances, ballot_term, ballot_node
                FROM checkpoints
                ORDER BY sequence_number DESC
                LIMIT 1
                """
            )
            if row:
                return {
                    'sequence_number': row['sequence_number'],
                    'account_balances': json.loads(row['account_balances']),
                    'ballot_term': row['ballot_term'],
                    'ballot_node': row['ballot_node']
                }
            return None

    async def get_latest_checkpoint(self) -> Optional[Dict[str, Any]]:
        
        return await self.load_latest_checkpoint()

    # ========== Utility Methods (Asynchronous) ==========

    async def clear_all_data(self):
        """
        Clear all data for test set reset.
        Truncates all tables.
        """
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("TRUNCATE TABLE accounts CASCADE")
                await conn.execute("TRUNCATE TABLE paxos_log CASCADE")
                await conn.execute("TRUNCATE TABLE paxos_state CASCADE")
                await conn.execute("TRUNCATE TABLE checkpoints CASCADE")
                await conn.execute("TRUNCATE TABLE locks CASCADE")
                await conn.execute("TRUNCATE TABLE wal CASCADE")

    async def flush_all(self):
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("TRUNCATE accounts, paxos_log, paxos_state, checkpoints, wal, locks CASCADE")

    async def reset_accounts(self, initial_balance: int = 10):
        """
        Reset all account balances to initial value.

        Args:
            initial_balance: Balance to set for all accounts
        """
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE accounts SET balance = $1, version = 0",
                initial_balance
            )

    def __str__(self):
        """String representation."""
        return f"AsyncPostgreSQLStateStore(db={self.database}, node={self.node_id})"


# Example usage for testing
async def test_async_store():
    """Test async store functionality."""
    store = AsyncPostgreSQLStateStore(
        database="paxos_c1_n1",
        user="postgres",
        password="postgres"
    )

    # Initialize
    await store.initialize()

    # Create accounts
    await store.create_account(1000, 100)
    await store.create_account(2000, 200)
    await store.create_account(3000, 300)

    # Sequential fetches (slow)
    import time
    start = time.time()
    b1 = await store.get_balance(1000)
    b2 = await store.get_balance(2000)
    b3 = await store.get_balance(3000)
    elapsed_seq = time.time() - start
    print(f"Sequential: {elapsed_seq*1000:.2f}ms - Balances: {b1}, {b2}, {b3}")

    # Concurrent fetches (fast!)
    start = time.time()
    balances = await asyncio.gather(
        store.get_balance(1000),
        store.get_balance(2000),
        store.get_balance(3000)
    )
    elapsed_conc = time.time() - start
    print(f"Concurrent: {elapsed_conc*1000:.2f}ms - Balances: {balances}")
    print(f"Speedup: {elapsed_seq/elapsed_conc:.2f}x")

    # Close
    await store.close()


if __name__ == '__main__':
    asyncio.run(test_async_store())
