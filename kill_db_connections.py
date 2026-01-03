#!/usr/bin/env python3
"""Kill all active PostgreSQL connections to paxos databases"""

import asyncpg
import asyncio

DB_USER = "hitanshpaliwal"
DB_HOST = "localhost"
DB_PORT = 5432

async def kill_connections():
    """Terminate all connections to paxos databases"""
    paxos_dbs = [
        'paxos_c1_n1', 'paxos_c1_n2', 'paxos_c1_n3',
        'paxos_c2_n1', 'paxos_c2_n2', 'paxos_c2_n3',
        'paxos_c3_n1', 'paxos_c3_n2', 'paxos_c3_n3'
    ]

    # Connect to postgres database to run admin queries
    try:
        conn = await asyncpg.connect(
            user=DB_USER,
            database='postgres',
            host=DB_HOST,
            port=DB_PORT
        )

        for db_name in paxos_dbs:
            # Terminate all connections to this database
            result = await conn.execute(f"""
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = '{db_name}'
                AND pid != pg_backend_pid()
            """)
            print(f"✓ Terminated connections to {db_name}")

        await conn.close()
        print("\n✓ All database connections terminated")

    except Exception as e:
        print(f"Error terminating connections: {e}")

if __name__ == "__main__":
    asyncio.run(kill_connections())
