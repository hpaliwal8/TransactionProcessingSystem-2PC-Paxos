# PostgreSQL Database Setup Guide

This guide covers setting up PostgreSQL for the high-performance Paxos implementation with 2PC support.

## Prerequisites

### 1. Install PostgreSQL

**macOS (using Homebrew):**
```bash
brew install postgresql@15
brew services start postgresql@15
```

**Ubuntu/Debian:**
```bash
sudo apt update
sudo apt install postgresql postgresql-contrib
sudo systemctl start postgresql
sudo systemctl enable postgresql
```

**Windows:**
Download and install from: https://www.postgresql.org/download/windows/

### 2. Install Python Dependencies

```bash
pip install psycopg2-binary
```

Or install all project dependencies:
```bash
pip install -r requirements.txt
```

## Initial PostgreSQL Configuration

### 1. Set Admin Password

**macOS/Linux:**
```bash
sudo -u postgres psql
ALTER USER postgres PASSWORD 'postgres';
\q
```

**Or create a new superuser:**
```bash
sudo -u postgres createuser --superuser $USER
sudo -u postgres psql
ALTER USER $USER PASSWORD 'your_password';
\q
```

### 2. Configure PostgreSQL for 2PC

Edit `postgresql.conf` (usually in `/usr/local/var/postgresql@15/` on macOS or `/etc/postgresql/15/main/` on Linux):

```conf
# Increase max_prepared_transactions for 2PC support
max_prepared_transactions = 100

# Performance tuning for high throughput
max_connections = 200
shared_buffers = 256MB
effective_cache_size = 1GB
maintenance_work_mem = 64MB
checkpoint_completion_target = 0.9
wal_buffers = 16MB
default_statistics_target = 100
random_page_cost = 1.1
effective_io_concurrency = 200
work_mem = 4MB
min_wal_size = 1GB
max_wal_size = 4GB
```

**Restart PostgreSQL after changes:**
```bash
# macOS
brew services restart postgresql@15

# Linux
sudo systemctl restart postgresql
```

## Database Setup for Paxos Clusters

### Automatic Setup (Recommended)

Setup all databases for 3 clusters with 3 nodes each:

```bash
python db_setup.py setup \
  --host localhost \
  --port 5432 \
  --admin-user postgres \
  --admin-password postgres \
  --clusters 3 \
  --nodes-per-cluster 3
```

This creates:
- `paxos_c1_n1`, `paxos_c1_n2`, `paxos_c1_n3` (Cluster 1)
- `paxos_c2_n1`, `paxos_c2_n2`, `paxos_c2_n3` (Cluster 2)
- `paxos_c3_n1`, `paxos_c3_n2`, `paxos_c3_n3` (Cluster 3)

### Manual Setup

Create a single database:
```bash
python db_setup.py create \
  --database paxos_c1_n1 \
  --user paxos_user \
  --password paxos_pass \
  --admin-password postgres
```

### Test Connection

```bash
python db_setup.py test \
  --database paxos_c1_n1 \
  --user paxos_user \
  --password paxos_pass
```

### Drop Database (Cleanup)

```bash
python db_setup.py drop \
  --database paxos_c1_n1 \
  --admin-password postgres
```

## Database Schema

Each node database contains:

### 1. **accounts** table
```sql
- account_id (PK): Account identifier (1-9000)
- balance: Current balance
- version: Optimistic locking version
- updated_at: Last update timestamp
```

### 2. **paxos_log** table
```sql
- sequence_number (PK): Paxos sequence number
- ballot_term: Current ballot term
- ballot_node: Current ballot node ID
- request_data: Transaction data (JSON)
- status: ACCEPTED, COMMITTED, EXECUTED
- phase: 2PC phase (P, C, A, or empty)
- created_at: Entry timestamp
```

### 3. **paxos_state** table
```sql
- key (PK): State key
- value: State value (JSON)
- updated_at: Last update timestamp
```

### 4. **checkpoints** table
```sql
- sequence_number (PK): Checkpoint sequence
- account_balances: Full account state (JSONB)
- ballot_term: Ballot term at checkpoint
- ballot_node: Ballot node at checkpoint
- created_at: Checkpoint timestamp
```

### 5. **locks** table
```sql
- account_id (PK): Locked account
- transaction_id: Transaction holding lock
- locked_at: Lock acquisition time
```

### 6. **wal** table (Write-Ahead Log)
```sql
- transaction_id (PK): Transaction ID
- account_ids: Affected accounts (array)
- before_state: State before transaction (JSONB)
- created_at: WAL entry timestamp
```

## Performance Indexes

The schema includes optimized indexes:

- `idx_account_balance`: Fast balance lookups
- `idx_modified_accounts`: Quick access to modified accounts (balance != 10)
- `idx_log_status`: Status-based log queries
- `idx_log_phase`: 2PC phase queries
- `idx_checkpoint_seq`: Latest checkpoint retrieval

## Connection Pooling

The implementation uses **psycopg2 ThreadedConnectionPool**:

- Min connections: 2 per node
- Max connections: 20 per node
- Total: Up to 180 connections for 9 nodes

Ensure PostgreSQL `max_connections` >= 200.

## Cluster-to-Database Mapping

### Cluster 1 (Data items 1-3000)
- Node 1 (port 8001): `paxos_c1_n1`
- Node 2 (port 8002): `paxos_c1_n2`
- Node 3 (port 8003): `paxos_c1_n3`

### Cluster 2 (Data items 3001-6000)
- Node 4 (port 8004): `paxos_c2_n1`
- Node 5 (port 8005): `paxos_c2_n2`
- Node 6 (port 8006): `paxos_c2_n3`

### Cluster 3 (Data items 6001-9000)
- Node 7 (port 8007): `paxos_c3_n1`
- Node 8 (port 8008): `paxos_c3_n2`
- Node 9 (port 8009): `paxos_c3_n3`

## Verification

### Check Databases

```bash
psql -U postgres -c "\l" | grep paxos
```

### Check Tables in a Database

```bash
psql -U paxos_user -d paxos_c1_n1 -c "\dt"
```

### Check Account Data

```bash
psql -U paxos_user -d paxos_c1_n1 -c "SELECT COUNT(*) FROM accounts;"
```

### Monitor Prepared Transactions (2PC)

```bash
psql -U paxos_user -d paxos_c1_n1 -c "SELECT * FROM pg_prepared_xacts;"
```

## Troubleshooting

### Connection Refused

```bash
# Check if PostgreSQL is running
brew services list | grep postgresql   # macOS
sudo systemctl status postgresql       # Linux

# Check port
lsof -i :5432
```

### Authentication Failed

Update `pg_hba.conf` to allow local connections:
```conf
# IPv4 local connections:
host    all             all             127.0.0.1/32            md5
```

Restart PostgreSQL after changes.

### Too Many Connections

Increase `max_connections` in `postgresql.conf`:
```conf
max_connections = 200
```

### 2PC Not Working

Ensure `max_prepared_transactions > 0` in `postgresql.conf`:
```conf
max_prepared_transactions = 100
```

## Performance Monitoring

### Query Performance

```sql
-- Enable query timing
\timing

-- Check slow queries
SELECT query, mean_exec_time, calls
FROM pg_stat_statements
ORDER BY mean_exec_time DESC
LIMIT 10;
```

### Connection Usage

```sql
SELECT count(*) AS total_connections,
       sum(CASE WHEN state = 'active' THEN 1 ELSE 0 END) AS active_connections,
       sum(CASE WHEN state = 'idle' THEN 1 ELSE 0 END) AS idle_connections
FROM pg_stat_activity;
```

### Database Size

```sql
SELECT pg_size_pretty(pg_database_size('paxos_c1_n1'));
```

## Backup and Recovery

### Backup a Database

```bash
pg_dump -U paxos_user paxos_c1_n1 > backup_c1_n1.sql
```

### Restore a Database

```bash
psql -U paxos_user paxos_c1_n1 < backup_c1_n1.sql
```

## Next Steps

After database setup:

1. **Update node configuration** to use PostgreSQL
2. **Test with single cluster** before multi-cluster
3. **Benchmark performance** to verify 3000+ TPS target
4. **Implement 2PC** using PREPARE TRANSACTION

## Resources

- [PostgreSQL Documentation](https://www.postgresql.org/docs/)
- [psycopg2 Documentation](https://www.psycopg.org/docs/)
- [PostgreSQL Performance Tuning](https://wiki.postgresql.org/wiki/Performance_Optimization)
- [2PC in PostgreSQL](https://www.postgresql.org/docs/current/sql-prepare-transaction.html)
