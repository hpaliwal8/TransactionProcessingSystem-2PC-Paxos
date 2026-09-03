"""
Cluster and shard configuration for multi-cluster Paxos with 2PC.
Defines the mapping of data items to clusters and nodes.
"""

from typing import Dict, List, Tuple, Optional
import json
import os
import time


class ClusterConfig:

    # System-wide configuration
    NUM_CLUSTERS = 3
    NODES_PER_CLUSTER = 3
    TOTAL_NODES = NUM_CLUSTERS * NODES_PER_CLUSTER

    # Data partitioning
    TOTAL_DATA_ITEMS = 9000
    ITEMS_PER_CLUSTER = TOTAL_DATA_ITEMS // NUM_CLUSTERS  # 3000 items per cluster

    # Cluster definitions
    CLUSTERS = {
        1: {
            'id': 1,
            'name': 'c1',
            'data_range': (1, 3000),
            'nodes': [1, 2, 3],
            'ports': [8001, 8002, 8003],
            'database': 'paxos_c1'
        },
        2: {
            'id': 2,
            'name': 'c2',
            'data_range': (3001, 6000),
            'nodes': [4, 5, 6],
            'ports': [8004, 8005, 8006],
            'database': 'paxos_c2'
        },
        3: {
            'id': 3,
            'name': 'c3',
            'data_range': (6001, 9000),
            'nodes': [7, 8, 9],
            'ports': [8007, 8008, 8009],
            'database': 'paxos_c3'
        }
    }

    # Node to cluster mapping
    NODE_TO_CLUSTER = {
        1: 1, 2: 1, 3: 1,  # Cluster 1
        4: 2, 5: 2, 6: 2,  # Cluster 2
        7: 3, 8: 3, 9: 3   # Cluster 3
    }

    # Port to node mapping
    PORT_TO_NODE = {
        8001: 1, 8002: 2, 8003: 3,
        8004: 4, 8005: 5, 8006: 6,
        8007: 7, 8008: 8, 8009: 9
    }

    # Node to port mapping
    NODE_TO_PORT = {v: k for k, v in PORT_TO_NODE.items()}

    # Initial leaders (first node of each cluster)
    INITIAL_LEADERS = {
        1: 8001,  # Cluster 1: node 1
        2: 8004,  # Cluster 2: node 4
        3: 8007   # Cluster 3: node 7
    }

    # Database configuration
    DB_HOST = 'localhost'
    DB_PORT = 5432
    DB_USER = 'paxos_user'
    DB_PASSWORD = 'paxos_pass'

    # Custom (resharded) mapping overrides loaded from disk
    CUSTOM_MAPPING_FILE = os.path.join(
        os.path.dirname(os.path.dirname(__file__)), "current_shard_mapping.json"
    )
    _CUSTOM_MAPPING: Dict[int, int] = {}
    _MAPPING_FILE_MTIME: float = 0.0  # Last modification time of mapping file

    _LAST_MAPPING_CHECK: float = 0.0
    _CLUSTER_CACHE: Dict[int, int] = {}  # account -> cluster, cleared when the mapping reloads
    MAPPING_CHECK_INTERVAL = 1.0  # seconds between stat() checks of the mapping file

    @classmethod
    def _check_and_reload_mapping(cls) -> None:
        """Reload the mapping file if it changed; the stat() is rate-limited because
        this runs on every routing lookup, several times per transaction."""
        now = time.monotonic()
        if now - cls._LAST_MAPPING_CHECK < cls.MAPPING_CHECK_INTERVAL:
            return
        cls._LAST_MAPPING_CHECK = now
        try:
            if os.path.exists(cls.CUSTOM_MAPPING_FILE):
                mtime = os.path.getmtime(cls.CUSTOM_MAPPING_FILE)
                if mtime > cls._MAPPING_FILE_MTIME:
                    cls.load_custom_mapping()
                    cls._MAPPING_FILE_MTIME = mtime
        except Exception:
            pass  # Ignore errors, use existing mapping

    @classmethod
    def load_custom_mapping(cls) -> None:
        """Load persisted shard mapping overrides if the file exists."""
        try:
            if os.path.exists(cls.CUSTOM_MAPPING_FILE):
                with open(cls.CUSTOM_MAPPING_FILE, "r") as f:
                    data = json.load(f)
                    mappings = data.get("mappings", {}) if isinstance(data, dict) else {}
                    # Normalize keys to int
                    cls._CUSTOM_MAPPING = {int(k): int(v) for k, v in mappings.items()}
                    cls._CLUSTER_CACHE.clear()
                    return
        except Exception:
            # On any failure, fall back to defaults
            pass
        cls._CUSTOM_MAPPING = {}
        cls._CLUSTER_CACHE.clear()

    @classmethod
    def get_default_cluster_for_account(cls, account_id: int) -> int:
        """Get cluster based on default range-based partitioning (ignores custom mapping)."""
        if isinstance(account_id, str):
            account_id = int(account_id)
        if account_id <= 3000:
            return 1
        elif account_id <= 6000:
            return 2
        else:
            return 3

    @classmethod
    def get_cluster_for_account(cls, account_id: int) -> int:
        # Convert to int if it's a string
        if isinstance(account_id, str):
            account_id = int(account_id)

        # Auto-reload mapping if file changed
        cls._check_and_reload_mapping()

        cluster = cls._CLUSTER_CACHE.get(account_id)
        if cluster is not None:
            return cluster

        # Check custom overrides first (resharding)
        cluster = cls._CUSTOM_MAPPING.get(account_id) if cls._CUSTOM_MAPPING else None
        if not cluster:
            cluster = cls.get_default_cluster_for_account(account_id)
        cls._CLUSTER_CACHE[account_id] = cluster
        return cluster

    @classmethod
    def get_cluster_for_node(cls, node_id: int) -> int:
        return cls.NODE_TO_CLUSTER.get(node_id)

    @classmethod
    def get_cluster_for_port(cls, port: int) -> int:
        node_id = cls.PORT_TO_NODE.get(port)
        return cls.get_cluster_for_node(node_id) if node_id else None

    @classmethod
    def get_cluster_info(cls, cluster_id: int) -> Dict:
        return cls.CLUSTERS.get(cluster_id)

    @classmethod
    def get_account_range(cls, cluster_id: int) -> Tuple[int, int]:
        cluster_info = cls.CLUSTERS.get(cluster_id)
        return cluster_info['data_range'] if cluster_info else None

    @classmethod
    def get_cluster_nodes(cls, cluster_id: int) -> List[int]:
        cluster_info = cls.CLUSTERS.get(cluster_id)
        return cluster_info['nodes'] if cluster_info else []

    @classmethod
    def get_cluster_ports(cls, cluster_id: int) -> List[int]:
        cluster_info = cls.CLUSTERS.get(cluster_id)
        return cluster_info['ports'] if cluster_info else []

    @classmethod
    def get_data_range(cls, cluster_id: int) -> Tuple[int, int]:
        cluster_info = cls.CLUSTERS.get(cluster_id)
        return cluster_info['data_range'] if cluster_info else (0, 0)

    @classmethod
    def is_cross_shard_transaction(cls, sender_id: int, receiver_id: int) -> bool:
        sender_cluster = cls.get_cluster_for_account(sender_id)
        receiver_cluster = cls.get_cluster_for_account(receiver_id)
        return sender_cluster != receiver_cluster

    @classmethod
    def get_coordinator_cluster(cls, sender_id: int, receiver_id: int) -> int:
        return cls.get_cluster_for_account(sender_id)

    @classmethod
    def get_participant_cluster(cls, sender_id: int, receiver_id: int) -> int:
        return cls.get_cluster_for_account(receiver_id)

    @classmethod
    def get_leader_port(cls, cluster_id: int) -> int:
        return cls.INITIAL_LEADERS.get(cluster_id)

    @classmethod
    def get_database_name(cls, node_id: int) -> str:
        cluster_id = cls.get_cluster_for_node(node_id)
        # Node number within cluster (1, 2, or 3)
        node_in_cluster = ((node_id - 1) % cls.NODES_PER_CLUSTER) + 1
        return f"paxos_c{cluster_id}_n{node_in_cluster}"

    @classmethod
    def get_all_ports(cls) -> List[int]:
        return list(cls.PORT_TO_NODE.keys())

    @classmethod
    def get_peer_ports(cls, port: int) -> List[int]:
        cluster_id = cls.get_cluster_for_port(port)
        if cluster_id:
            cluster_ports = cls.get_cluster_ports(cluster_id)
            return [p for p in cluster_ports if p != port]
        return []

    @classmethod
    def validate_account_id(cls, account_id: int) -> bool:
        return 1 <= account_id <= cls.TOTAL_DATA_ITEMS

    @classmethod
    def print_configuration(cls):
        """
        Print the current cluster configuration (for debugging).
        """
        print("="*60)
        print("  CLUSTER CONFIGURATION")
        print("="*60)
        print(f"\nTotal Clusters: {cls.NUM_CLUSTERS}")
        print(f"Nodes per Cluster: {cls.NODES_PER_CLUSTER}")
        print(f"Total Nodes: {cls.TOTAL_NODES}")
        print(f"Total Data Items: {cls.TOTAL_DATA_ITEMS}")
        print(f"Items per Cluster: {cls.ITEMS_PER_CLUSTER}\n")

        for cluster_id in range(1, cls.NUM_CLUSTERS + 1):
            info = cls.get_cluster_info(cluster_id)
            print(f"Cluster {cluster_id} ({info['name']}):")
            print(f"  Data Range: {info['data_range'][0]}-{info['data_range'][1]}")
            print(f"  Nodes: {info['nodes']}")
            print(f"  Ports: {info['ports']}")
            print(f"  Database: {info['database']}_n[1-3]")
            print(f"  Initial Leader: Port {cls.get_leader_port(cluster_id)}")
            print()


# Example usage
if __name__ == '__main__':
    # Print configuration
    ClusterConfig.print_configuration()

    # Test account routing
    print("Account Routing Examples:")
    print(f"  Account 1500 -> Cluster {ClusterConfig.get_cluster_for_account(1500)}")
    print(f"  Account 4500 -> Cluster {ClusterConfig.get_cluster_for_account(4500)}")
    print(f"  Account 7500 -> Cluster {ClusterConfig.get_cluster_for_account(7500)}")

    # Test cross-shard detection
    print("\nCross-Shard Transaction Detection:")
    print(f"  (100, 200): Cross-shard = {ClusterConfig.is_cross_shard_transaction(100, 200)}")
    print(f"  (100, 4000): Cross-shard = {ClusterConfig.is_cross_shard_transaction(100, 4000)}")
    print(f"  (4000, 7000): Cross-shard = {ClusterConfig.is_cross_shard_transaction(4000, 7000)}")

    # Test database names
    print("\nDatabase Names:")
    for node_id in [1, 4, 7, 9]:
        print(f"  Node {node_id}: {ClusterConfig.get_database_name(node_id)}")
