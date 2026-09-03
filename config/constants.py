"""
System-wide constants for Paxos and 2PC configuration.
"""

# Account Configuration
INITIAL_ACCOUNT_BALANCE = 10

# Paxos Configuration
NOOP_CLIENT_ID = "__NOOP__"
NOOP_SENDER_ID = "__NOOP_SENDER__"
NOOP_RECEIVER_ID = "__NOOP_RECEIVER__"

# Timeout Configuration (milliseconds)
LEADER_TIMEOUT_MIN = 400
LEADER_TIMEOUT_MAX = 700
ELECTION_COOLDOWN = 400  # milliseconds
HEARTBEAT_INTERVAL = 200  # milliseconds
CLIENT_REQUEST_TIMEOUT = 5000  # 5 seconds
TWO_PC_TIMEOUT = 10000  # 10 seconds for 2PC operations

# Checkpoint Configuration
DEFAULT_CHECKPOINT_PERIOD = 100  # Generate checkpoint every N commits (each one is 2 file writes + 2 RPCs)
ENABLE_LOG_TRIMMING = False  # Keep logs for debugging by default

# 2PC Configuration
ENABLE_2PC_LOGGING = True
MAX_LOCK_WAIT_TIME = 5000  # milliseconds
WAL_RETENTION_PERIOD = 3600  # seconds (1 hour)

# Performance Configuration
MAX_CONCURRENT_REQUESTS = 1000
BATCH_SIZE = 100  # For batch operations
CONNECTION_POOL_MIN = 2
CONNECTION_POOL_MAX = 20

# Client Configuration
CLIENT_PORT = 9001
MAX_RETRY_ATTEMPTS = 3
RETRY_BACKOFF_MS = 100

# Logging Configuration
LOG_LEVEL = "INFO"  # DEBUG, INFO, WARNING, ERROR
ENABLE_PERFORMANCE_LOGGING = True

# Testing Configuration
TEST_MODE = False  # Set to True for faster timeouts in testing
