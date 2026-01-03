from .constants import DEFAULT_CHECKPOINT_PERIOD
from .cluster_config import ClusterConfig

# Load custom shard mapping (if any) at import time
ClusterConfig.load_custom_mapping()
