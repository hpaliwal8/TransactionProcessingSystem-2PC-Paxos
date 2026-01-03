"""
Offline migration manager for resharding.
Copies account rows between cluster databases when mappings change.
"""

import psycopg2
from typing import Dict, List, Tuple
from config.cluster_config import ClusterConfig


class MigrationManager:
    def __init__(self, db_config_base=None):
        self.db_config_base = db_config_base or {
            "host": ClusterConfig.DB_HOST,
            "port": ClusterConfig.DB_PORT,
            "user": ClusterConfig.DB_USER,
            "password": ClusterConfig.DB_PASSWORD,
        }

    def _read_balance(self, cluster_id: int, account_id: int) -> Tuple[bool, int]:
        """Read balance from node 1 of the cluster (representative)."""
        db_name = f"paxos_c{cluster_id}_n1"
        conn = None
        try:
            db_cfg = {**self.db_config_base, "database": db_name}
            conn = psycopg2.connect(**db_cfg)
            cur = conn.cursor()
            cur.execute("SELECT balance FROM accounts WHERE account_id = %s", (str(account_id),))
            row = cur.fetchone()
            return True, row[0] if row else 10  # default starting balance if missing
        except Exception:
            return False, 0
        finally:
            if conn:
                cur.close()
                conn.close()

    def _write_balance(self, cluster_id: int, account_id: int, balance: int) -> bool:
        """Write balance to ALL replicas (n1, n2, n3) in the cluster."""
        nodes = [1, 2, 3]  # All 3 replicas
        success_count = 0

        for node_id in nodes:
            db_name = f"paxos_c{cluster_id}_n{node_id}"
            conn = None
            try:
                db_cfg = {**self.db_config_base, "database": db_name}
                conn = psycopg2.connect(**db_cfg)
                cur = conn.cursor()
                cur.execute(
                    """
                    INSERT INTO accounts (account_id, balance, version)
                    VALUES (%s, %s, 0)
                    ON CONFLICT (account_id) DO UPDATE SET balance = EXCLUDED.balance;
                    """,
                    (str(account_id), balance),
                )
                conn.commit()
                success_count += 1
            except Exception:
                pass  # Continue trying other replicas
            finally:
                if conn:
                    cur.close()
                    conn.close()

        # Require at least 2/3 replicas to succeed (quorum)
        return success_count >= 2

    def _delete_account(self, cluster_id: int, account_id: int) -> bool:
        """Delete account from ALL replicas (n1, n2, n3) in the cluster."""
        nodes = [1, 2, 3]  # All 3 replicas
        success_count = 0

        for node_id in nodes:
            db_name = f"paxos_c{cluster_id}_n{node_id}"
            conn = None
            try:
                db_cfg = {**self.db_config_base, "database": db_name}
                conn = psycopg2.connect(**db_cfg)
                cur = conn.cursor()
                cur.execute("DELETE FROM accounts WHERE account_id = %s", (str(account_id),))
                conn.commit()
                success_count += 1
            except Exception:
                pass  # Continue trying other replicas
            finally:
                if conn:
                    cur.close()
                    conn.close()

        # Require at least 2/3 replicas to succeed (quorum)
        return success_count >= 2

    def migrate(self, old_mapping: Dict[int, int], new_mapping: Dict[int, int]) -> Dict:
        to_move: List[Tuple[int, int, int]] = []
        for acct, new_cluster in new_mapping.items():
            old_cluster = old_mapping.get(acct)
            if old_cluster is None:
                # Use DEFAULT cluster (range-based), not get_cluster_for_account
                # which may return the new mapping due to auto-reload
                old_cluster = ClusterConfig.get_default_cluster_for_account(acct)
            if old_cluster != new_cluster:
                to_move.append((acct, old_cluster, new_cluster))

        moved = 0
        failed = []
        for acct, src, dst in to_move:
            ok, bal = self._read_balance(src, acct)
            if not ok:
                failed.append((acct, src, dst, "read_failed"))
                continue
            if not self._write_balance(dst, acct, bal):
                failed.append((acct, src, dst, "write_failed"))
                continue
            if not self._delete_account(src, acct):
                # Not fatal for correctness (duplicate), but record
                failed.append((acct, src, dst, "delete_failed"))
                continue  # Don't count as moved if delete failed
            # All steps succeeded
            moved += 1

        return {"moved": moved, "failed": failed, "requested": len(to_move)}
