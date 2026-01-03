"""
Reshard coordinator: ties together partitioning, migration, and persistence.
"""

import json
import time
from typing import Dict, List
from config.cluster_config import ClusterConfig
from resharding.hypergraph_partitioner import HypergraphPartitioner
from resharding.migration_manager import MigrationManager


class ReshardCoordinator:
    def __init__(self, mapping_file: str = None):
        self.mapping_file = mapping_file or ClusterConfig.CUSTOM_MAPPING_FILE
        self.migrator = MigrationManager()

    def _load_current_mapping(self) -> Dict[int, int]:
        if ClusterConfig._CUSTOM_MAPPING:
            return dict(ClusterConfig._CUSTOM_MAPPING)
        return {}

    def _persist_mapping(self, mapping: Dict[int, int]) -> None:
        payload = {
            "version": 1,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "num_clusters": ClusterConfig.NUM_CLUSTERS,
            "mappings": {str(k): int(v) for k, v in mapping.items()},
        }
        with open(self.mapping_file, "w") as f:
            json.dump(payload, f, indent=2)

    def _calculate_edge_cuts(self, transactions: List[Dict], mapping: Dict[int, int]) -> int:
        """
        Count cross-cluster edges given a mapping.
        An edge is "cut" if sender and receiver are in different clusters.
        """
        edge_cuts = 0
        for tx in transactions:
            sender_id = tx.get('sender')
            receiver_id = tx.get('receiver')

            # Get cluster assignments
            sender_cluster = mapping.get(sender_id)
            if sender_cluster is None:
                sender_cluster = ClusterConfig.get_cluster_for_account(sender_id)

            receiver_cluster = mapping.get(receiver_id)
            if receiver_cluster is None:
                receiver_cluster = ClusterConfig.get_cluster_for_account(receiver_id)

            # Count if cross-cluster
            if sender_cluster != receiver_cluster:
                edge_cuts += 1

        return edge_cuts

    def execute_reshard(self, transactions: List[Dict]) -> Dict:
        old_mapping = self._load_current_mapping()

        # Count unique accounts in transaction set
        unique_accounts = set()
        for tx in transactions:
            unique_accounts.add(tx.get('sender'))
            unique_accounts.add(tx.get('receiver'))

        # Calculate edge cuts before resharding
        edge_cuts_before = self._calculate_edge_cuts(transactions, old_mapping)

        partitioner = HypergraphPartitioner(transactions)
        new_mapping = partitioner.partition(
            num_clusters=ClusterConfig.NUM_CLUSTERS,
            current_mapping=old_mapping,
        )

        # Calculate edge cuts after resharding
        edge_cuts_after = self._calculate_edge_cuts(transactions, new_mapping)

        # Calculate improvement
        if edge_cuts_before > 0:
            edge_cut_reduction_pct = 100.0 * (edge_cuts_before - edge_cuts_after) / edge_cuts_before
        else:
            edge_cut_reduction_pct = 0.0

        migration_summary = self.migrator.migrate(old_mapping, new_mapping)

        # Check if any migrations failed
        failed = migration_summary.get("failed", [])
        requested = migration_summary.get("requested", 0)
        moved = migration_summary.get("moved", 0)

        if failed:
            # Some migrations failed - DO NOT persist new mapping (rollback)
            return {
                "moved": moved,
                "failed": failed,
                "requested": requested,
                "accounts_in_set": len(unique_accounts),
                "mapping_size": len(new_mapping),
                "edge_cuts_before": edge_cuts_before,
                "edge_cuts_after": edge_cuts_after,
                "edge_cut_reduction_pct": edge_cut_reduction_pct,
                "rollback": True,
                "error": f"{len(failed)} migration(s) failed - keeping old mapping"
            }

        # All migrations succeeded - persist new mapping
        if new_mapping:  # Only persist if there's a mapping
            self._persist_mapping(new_mapping)
            ClusterConfig.load_custom_mapping()

        return {
            "moved": moved,
            "failed": [],
            "requested": requested,
            "accounts_in_set": len(unique_accounts),
            "mapping_size": len(new_mapping),
            "edge_cuts_before": edge_cuts_before,
            "edge_cuts_after": edge_cuts_after,
            "edge_cut_reduction_pct": edge_cut_reduction_pct,
            "rollback": False,
        }
