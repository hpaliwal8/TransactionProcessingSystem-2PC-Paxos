
from typing import Dict, List
from collections import defaultdict
from config.cluster_config import ClusterConfig


class HypergraphPartitioner:
    """
    Greedy migration-cost-aware partitioner.

    Only moves an account if it has more transaction edges to another cluster
    than to its current cluster. This minimizes unnecessary migrations while
    reducing cross-shard transactions.
    """

    def __init__(self, transactions: List[Dict]):
        self.transactions = transactions

    def _get_cluster_for_account(self, account: int, current_mapping: Dict[int, int]) -> int:
        """Get cluster for account, falling back to default range-based mapping."""
        if account in current_mapping:
            return current_mapping[account]
        return ClusterConfig.get_cluster_for_account(account)

    def partition(self, num_clusters: int, current_mapping: Dict[int, int]) -> Dict[int, int]:
        if num_clusters <= 1:
            return dict(current_mapping)

        # Build weighted graph: edges between accounts weighted by transaction frequency
        edge_weights = defaultdict(int)
        for tx in self.transactions:
            u = int(tx.get("sender"))
            v = int(tx.get("receiver"))
            if u == v:
                continue
            key = (min(u, v), max(u, v))
            edge_weights[key] += 1

        if not edge_weights:
            return dict(current_mapping)

        # Collect all accounts that participated in transactions
        transacting_accounts = set()
        for (u, v) in edge_weights.keys():
            transacting_accounts.add(u)
            transacting_accounts.add(v)

        # Build adjacency list with weights for each account
        # account -> [(neighbor, weight), ...]
        adjacency = defaultdict(list)
        for (u, v), weight in edge_weights.items():
            adjacency[u].append((v, weight))
            adjacency[v].append((u, weight))

        # Start with current mapping (will add entries for moved accounts)
        new_mapping = dict(current_mapping)

        # For each transacting account, decide if it should move
        for account in transacting_accounts:
            current_cluster = self._get_cluster_for_account(account, current_mapping)

            # Count weighted edges to each cluster
            edges_to_cluster = defaultdict(int)
            for neighbor, weight in adjacency[account]:
                neighbor_cluster = self._get_cluster_for_account(neighbor, new_mapping)
                edges_to_cluster[neighbor_cluster] += weight

            if not edges_to_cluster:
                continue

            # Find the cluster with the most edges
            best_cluster = max(edges_to_cluster.keys(), key=lambda c: edges_to_cluster[c])
            edges_to_best = edges_to_cluster[best_cluster]
            edges_to_current = edges_to_cluster.get(current_cluster, 0)

            # Only move if strictly better (more edges to another cluster)
            if edges_to_best > edges_to_current:
                new_mapping[account] = best_cluster

        return new_mapping
