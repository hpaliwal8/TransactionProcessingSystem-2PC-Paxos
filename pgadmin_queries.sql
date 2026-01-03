-- ============================================================================
-- USEFUL PGADMIN QUERIES FOR PAXOS PROJECT
-- ============================================================================
-- Copy-paste these into pgAdmin's Query Tool
-- Select the database first, then run the query (F5)
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. VIEW ALL ACCOUNTS
-- Shows all accounts with their balances and last update time
-- ----------------------------------------------------------------------------
SELECT
    account_id,
    balance,
    version,
    created_at,
    updated_at
FROM accounts
ORDER BY account_id;


-- ----------------------------------------------------------------------------
-- 2. CHECK SPECIFIC TEST ACCOUNTS
-- Use this after running tests to verify balances
-- Modify the account IDs based on your test
-- ----------------------------------------------------------------------------
SELECT
    account_id,
    balance,
    version,
    updated_at
FROM accounts
WHERE account_id IN (1000, 1500, 2000, 4000, 4500, 7000, 7500)
ORDER BY account_id;


-- ----------------------------------------------------------------------------
-- 3. ACCOUNT SUMMARY STATISTICS
-- Shows count, total balance, min/max balances
-- ----------------------------------------------------------------------------
SELECT
    COUNT(*) as total_accounts,
    SUM(balance) as total_balance,
    AVG(balance) as avg_balance,
    MIN(balance) as min_balance,
    MAX(balance) as max_balance
FROM accounts;


-- ----------------------------------------------------------------------------
-- 4. VIEW LATEST CHECKPOINT
-- Shows the most recent Paxos checkpoint
-- ----------------------------------------------------------------------------
SELECT
    sequence_number,
    ballot_term,
    ballot_node_id,
    cluster_id,
    created_at,
    LENGTH(account_balances::text) as data_size
FROM checkpoints
ORDER BY sequence_number DESC
LIMIT 1;


-- ----------------------------------------------------------------------------
-- 5. VIEW ALL CHECKPOINTS
-- Shows checkpoint history
-- ----------------------------------------------------------------------------
SELECT
    sequence_number,
    ballot_term,
    ballot_node_id,
    cluster_id,
    created_at
FROM checkpoints
ORDER BY sequence_number DESC;


-- ----------------------------------------------------------------------------
-- 6. RECENTLY UPDATED ACCOUNTS
-- Shows accounts modified in the last hour
-- ----------------------------------------------------------------------------
SELECT
    account_id,
    balance,
    version,
    updated_at
FROM accounts
WHERE updated_at > NOW() - INTERVAL '1 hour'
ORDER BY updated_at DESC;


-- ----------------------------------------------------------------------------
-- 7. ACCOUNTS WITH ZERO BALANCE
-- Useful for finding accounts that transferred all their money
-- ----------------------------------------------------------------------------
SELECT
    account_id,
    balance,
    version,
    updated_at
FROM accounts
WHERE balance = 0
ORDER BY account_id;


-- ----------------------------------------------------------------------------
-- 8. ACCOUNTS WITH NON-DEFAULT BALANCE
-- Finds accounts that have been involved in transactions (not 10 anymore)
-- ----------------------------------------------------------------------------
SELECT
    account_id,
    balance,
    version,
    updated_at
FROM accounts
WHERE balance != 10
ORDER BY account_id;


-- ----------------------------------------------------------------------------
-- 9. ACCOUNT ACTIVITY SUMMARY
-- Shows which accounts have been modified (version > 1)
-- ----------------------------------------------------------------------------
SELECT
    account_id,
    balance,
    version,
    updated_at
FROM accounts
WHERE version > 1
ORDER BY version DESC, updated_at DESC;


-- ----------------------------------------------------------------------------
-- 10. DATABASE SCHEMA INFORMATION
-- Shows all tables and their row counts
-- ----------------------------------------------------------------------------
SELECT
    schemaname,
    tablename,
    pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) AS size
FROM pg_tables
WHERE schemaname = 'public'
ORDER BY tablename;


-- ----------------------------------------------------------------------------
-- 11. INSERT TEST ACCOUNT (for testing)
-- Creates a new account with initial balance
-- ----------------------------------------------------------------------------
-- INSERT INTO accounts (account_id, balance)
-- VALUES (9999, 100)
-- ON CONFLICT (account_id) DO NOTHING;


-- ----------------------------------------------------------------------------
-- 12. UPDATE ACCOUNT BALANCE (for testing)
-- Manually set an account balance
-- ----------------------------------------------------------------------------
-- UPDATE accounts
-- SET balance = 50, version = version + 1, updated_at = CURRENT_TIMESTAMP
-- WHERE account_id = 9999;


-- ----------------------------------------------------------------------------
-- 13. DELETE TEST ACCOUNT (cleanup)
-- Remove a test account
-- ----------------------------------------------------------------------------
-- DELETE FROM accounts WHERE account_id = 9999;


-- ----------------------------------------------------------------------------
-- 14. CLEAR ALL ACCOUNTS (DANGEROUS - use with caution!)
-- Removes all accounts from the database
-- Uncomment only if you want to reset the database
-- ----------------------------------------------------------------------------
-- DELETE FROM accounts;


-- ----------------------------------------------------------------------------
-- 15. VIEW PREPARED STATEMENTS
-- Shows what prepared statements are active (from connection pooling)
-- ----------------------------------------------------------------------------
SELECT
    name,
    statement,
    prepare_time
FROM pg_prepared_statements
ORDER BY prepare_time DESC;


-- ----------------------------------------------------------------------------
-- 16. CHECK ACCOUNT RANGE FOR CLUSTER
-- Verify which account IDs exist (should match cluster shard range)
-- Cluster 1: 1-3000, Cluster 2: 3001-6000, Cluster 3: 6001-9000
-- ----------------------------------------------------------------------------
SELECT
    MIN(account_id) as min_account,
    MAX(account_id) as max_account,
    COUNT(*) as total_accounts
FROM accounts;


-- ----------------------------------------------------------------------------
-- 17. ACCOUNTS BY BALANCE RANGE
-- Group accounts by balance brackets
-- ----------------------------------------------------------------------------
SELECT
    CASE
        WHEN balance = 0 THEN '0'
        WHEN balance < 5 THEN '1-4'
        WHEN balance < 10 THEN '5-9'
        WHEN balance = 10 THEN '10 (default)'
        WHEN balance < 20 THEN '11-19'
        ELSE '20+'
    END as balance_range,
    COUNT(*) as count
FROM accounts
GROUP BY balance_range
ORDER BY balance_range;


-- ----------------------------------------------------------------------------
-- 18. VERIFY CLUSTER REPLICATION
-- Run this on all 3 nodes of a cluster (e.g., c1_n1, c1_n2, c1_n3)
-- Results should be identical across all nodes
-- ----------------------------------------------------------------------------
SELECT
    account_id,
    balance,
    version
FROM accounts
ORDER BY account_id;


-- ----------------------------------------------------------------------------
-- 19. CHECK FOR NEGATIVE BALANCES (should never happen!)
-- Safety check - all balances should be >= 0
-- ----------------------------------------------------------------------------
SELECT
    account_id,
    balance,
    updated_at
FROM accounts
WHERE balance < 0;


-- ----------------------------------------------------------------------------
-- 20. TRANSACTION HISTORY FROM CHECKPOINTS
-- Extract account balance changes from checkpoint data
-- This shows how balances evolved over time
-- ----------------------------------------------------------------------------
SELECT
    sequence_number,
    ballot_term,
    cluster_id,
    created_at,
    account_balances
FROM checkpoints
ORDER BY sequence_number DESC
LIMIT 5;


-- ============================================================================
-- QUICK REFERENCE: KEYBOARD SHORTCUTS IN PGADMIN
-- ============================================================================
-- F5              - Execute query
-- F7              - Execute EXPLAIN
-- Ctrl/Cmd + /    - Comment/uncomment line
-- Ctrl/Cmd + S    - Save query
-- Ctrl/Cmd + O    - Open query file
-- Ctrl/Cmd + F    - Find in query
-- Alt + Shift + Q - Open new query tool
-- ============================================================================


-- ============================================================================
-- EXAMPLE WORKFLOW: After Running Integration Tests
-- ============================================================================
-- 1. Run test: python3 client.py
-- 2. Open pgAdmin and select database (e.g., paxos_c1_n1)
-- 3. Open Query Tool (Alt + Shift + Q)
-- 4. Run Query #2 (CHECK SPECIFIC TEST ACCOUNTS)
-- 5. Verify balances match expected results
-- 6. Compare with other nodes in same cluster (Query #18)
-- 7. Check checkpoints (Query #4) to see Paxos state
-- ============================================================================
