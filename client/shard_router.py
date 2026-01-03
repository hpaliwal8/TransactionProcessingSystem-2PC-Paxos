"""
Shard router for client requests.
Routes transactions to the appropriate cluster based on data partitioning.
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.cluster_config import ClusterConfig
from typing import Tuple, Optional


class ShardRouter:

    def __init__(self):
        """Initialize shard router with cluster configuration."""
        self.cluster_config = ClusterConfig

    def route_balance_query(self, account_id: int) -> Tuple[int, int]:
        cluster_id = self.cluster_config.get_cluster_for_account(account_id)
        leader_port = self.cluster_config.get_leader_port(cluster_id)

        return cluster_id, leader_port

    def route_transfer(self, sender_id: int, receiver_id: int) -> Tuple[int, int, bool]:
        
        is_cross_shard = self.cluster_config.is_cross_shard_transaction(sender_id, receiver_id)

        # Always route to sender's cluster (coordinator)
        cluster_id = self.cluster_config.get_cluster_for_account(sender_id)
        leader_port = self.cluster_config.get_leader_port(cluster_id)

        return cluster_id, leader_port, is_cross_shard

    def get_participant_cluster(self, sender_id: int, receiver_id: int) -> Optional[int]:
        
        if not self.cluster_config.is_cross_shard_transaction(sender_id, receiver_id):
            return None

        return self.cluster_config.get_cluster_for_account(receiver_id)

    def get_cluster_leader_port(self, cluster_id: int) -> int:
        
        return self.cluster_config.get_leader_port(cluster_id)

    def get_all_cluster_leaders(self) -> dict:
        
        return {
            cluster_id: self.cluster_config.get_leader_port(cluster_id)
            for cluster_id in range(1, self.cluster_config.NUM_CLUSTERS + 1)
        }

    def validate_account_id(self, account_id: int) -> bool:
        
        return self.cluster_config.validate_account_id(account_id)


# Example usage
if __name__ == '__main__':
    router = ShardRouter()

    print("Testing Shard Router...\n")

    # Test balance query routing
    print("Balance Query Routing:")
    for account_id in [100, 4500, 8000]:
        cluster_id, leader_port = router.route_balance_query(account_id)
        print(f"  Account {account_id} -> Cluster {cluster_id}, Leader Port {leader_port}")

    # Test transfer routing
    print("\nTransfer Routing:")
    test_transfers = [
        (100, 200),     # Intra-shard (both in cluster 1)
        (100, 4000),    # Cross-shard (cluster 1 -> cluster 2)
        (5000, 8000),   # Cross-shard (cluster 2 -> cluster 3)
    ]

    for sender, receiver in test_transfers:
        cluster_id, leader_port, is_cross_shard = router.route_transfer(sender, receiver)
        txn_type = "Cross-shard" if is_cross_shard else "Intra-shard"
        print(f"  ({sender}, {receiver}): {txn_type} -> Cluster {cluster_id}, Port {leader_port}")

        if is_cross_shard:
            participant = router.get_participant_cluster(sender, receiver)
            print(f"    Participant Cluster: {participant}")

    # Test all cluster leaders
    print("\nAll Cluster Leaders:")
    leaders = router.get_all_cluster_leaders()
    for cluster_id, port in leaders.items():
        print(f"  Cluster {cluster_id}: Port {port}")

    # Test validation
    print("\nAccount Validation:")
    for account_id in [100, 9000, 10000]:
        valid = router.validate_account_id(account_id)
        print(f"  Account {account_id}: {'Valid' if valid else 'Invalid'}")
