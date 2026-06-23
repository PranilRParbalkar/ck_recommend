-- ============================================================================
-- DETERMINISTIC CLUSTERING KEY RECOMMENDATION ENGINE
-- ============================================================================
-- Produces top 50 recommendations with full elimination logic.
-- All intermediate results stored in ADMIN_DB.DUMMY as transient tables.
-- Prefix: CKR_ (Clustering Key Recommendation)
--
-- STEPS:
--   0. Configuration parameters
--   1. Table scan metrics (TABLE_PRUNING_HISTORY + TABLE_QUERY_PRUNING_HISTORY)
--   2. Proportional credit attribution (QUERY_ATTRIBUTION_HISTORY)
--   3. Column filter analysis (COLUMN_QUERY_PRUNING_HISTORY)
--   4. DML churn detection (TABLE_DML_HISTORY + QUERY_HISTORY)
--   5. Existing clustering key check (SNOWFLAKE.ACCOUNT_USAGE.TABLES)
--   6. Elimination rules & classification
--   7. Final scored recommendations with ALTER statements
-- ============================================================================
-- RE-RUN: Safe to re-run at any time. All tables are CREATE OR REPLACE TRANSIENT.
-- ============================================================================


-- ############################################################################
-- STEP 0: CONFIGURATION
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_CONFIG (
    PARAM_NAME VARCHAR,
    PARAM_VALUE FLOAT,
    DESCRIPTION VARCHAR
) AS
SELECT * FROM VALUES
    ('LOOKBACK_DAYS',           30,       'Analysis window in days'),
    ('CREDIT_RATE_USD',         2.76,     'Dollar cost per Snowflake credit'),
    ('MIN_PARTITIONS_SCANNED',  1000,     'Min total partitions scanned in period to qualify'),
    ('MIN_QUERIES',             10,       'Min queries touching the table to qualify'),
    ('MAX_PRUNE_PCT',           80,       'Max current pruning % to consider (already well-pruned tables excluded)'),
    ('MIN_TABLE_BYTES',         100000000,'Min table size in bytes (~100MB) for clustering to be worthwhile'),
    ('SAFETY_FACTOR',           0.70,     'Realistic fraction of avoidable IO recoverable via clustering'),
    ('TRUNCATE_THRESHOLD',      5,        'Truncate ops in 30d above which table is disqualified'),
    ('RELOAD_ROW_THRESHOLD',    0.50,     'If max single-op rows_removed / total_rows > this, its a reload pattern'),
    ('BULK_DELETE_OPS_THRESHOLD',10,      'Bulk delete operations (>1M rows each) above which table is flagged'),
    ('TOP_N',                   50,       'Number of final recommendations to produce')
;


-- ############################################################################
-- STEP 1: TABLE SCAN METRICS
-- Combines TABLE_PRUNING_HISTORY (scan volumes) with TABLE_QUERY_PRUNING_HISTORY
-- (query-level elapsed time and query counts)
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS AS
WITH cfg AS (
    SELECT MAX(CASE WHEN PARAM_NAME = 'LOOKBACK_DAYS' THEN PARAM_VALUE END) AS lookback_days,
           MAX(CASE WHEN PARAM_NAME = 'MIN_PARTITIONS_SCANNED' THEN PARAM_VALUE END) AS min_partitions,
           MAX(CASE WHEN PARAM_NAME = 'MIN_QUERIES' THEN PARAM_VALUE END) AS min_queries,
           MAX(CASE WHEN PARAM_NAME = 'MAX_PRUNE_PCT' THEN PARAM_VALUE END) AS max_prune_pct
    FROM ADMIN_DB.DUMMY.CKR_CONFIG
),
pruning_stats AS (
    SELECT
        tp.DATABASE_NAME,
        tp.SCHEMA_NAME,
        tp.TABLE_NAME,
        tp.TABLE_ID,
        SUM(tp.NUM_SCANS) AS total_scans,
        SUM(tp.PARTITIONS_SCANNED) AS partitions_scanned,
        SUM(tp.PARTITIONS_PRUNED) AS partitions_pruned,
        SUM(tp.ROWS_SCANNED) AS rows_scanned,
        SUM(tp.ROWS_PRUNED) AS rows_pruned,
        CASE WHEN SUM(tp.PARTITIONS_SCANNED) + SUM(tp.PARTITIONS_PRUNED) > 0
            THEN ROUND(SUM(tp.PARTITIONS_PRUNED) * 100.0 / (SUM(tp.PARTITIONS_SCANNED) + SUM(tp.PARTITIONS_PRUNED)), 2)
            ELSE 0 END AS current_pruning_pct
    FROM ADMIN_DB.ACCOUNT_USAGE.TABLE_PRUNING_HISTORY tp, cfg
    WHERE tp.START_TIME >= DATEADD('day', -cfg.lookback_days, CURRENT_TIMESTAMP())
    GROUP BY 1, 2, 3, 4
),
query_stats AS (
    SELECT
        tqp.TABLE_ID,
        SUM(tqp.NUM_QUERIES) AS total_queries,
        SUM(tqp.AGGREGATE_QUERY_ELAPSED_TIME) AS total_elapsed_ms,
        SUM(tqp.AGGREGATE_QUERY_EXECUTION_TIME) AS total_execution_ms,
        COUNT(DISTINCT tqp.QUERY_HASH) AS distinct_query_hashes
    FROM ADMIN_DB.ACCOUNT_USAGE.TABLE_QUERY_PRUNING_HISTORY tqp, cfg
    WHERE tqp.INTERVAL_START_TIME >= DATEADD('day', -cfg.lookback_days, CURRENT_TIMESTAMP())
    GROUP BY 1
)
SELECT
    ps.DATABASE_NAME,
    ps.SCHEMA_NAME,
    ps.TABLE_NAME,
    ps.TABLE_ID,
    ps.total_scans,
    ps.partitions_scanned,
    ps.partitions_pruned,
    ps.current_pruning_pct,
    ps.rows_scanned,
    ps.rows_pruned,
    qs.total_queries,
    ROUND(qs.total_elapsed_ms / 1000.0, 1) AS total_elapsed_sec,
    ROUND(qs.total_execution_ms / 1000.0, 1) AS total_execution_sec,
    qs.distinct_query_hashes
FROM pruning_stats ps
JOIN query_stats qs ON ps.TABLE_ID = qs.TABLE_ID
CROSS JOIN cfg
WHERE ps.partitions_scanned >= cfg.min_partitions
  AND ps.current_pruning_pct <= cfg.max_prune_pct
  AND qs.total_queries >= cfg.min_queries
;


-- ############################################################################
-- STEP 2: PROPORTIONAL CREDIT ATTRIBUTION
-- Splits query credits across tables proportional to partitions scanned.
-- A query touching table A (10K partitions) and table B (90K partitions)
-- attributes 10% of credits to A and 90% to B.
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_STEP2_CREDIT_ATTRIBUTION AS
WITH cfg AS (
    SELECT MAX(CASE WHEN PARAM_NAME = 'LOOKBACK_DAYS' THEN PARAM_VALUE END) AS lookback_days
    FROM ADMIN_DB.DUMMY.CKR_CONFIG
),
per_query_table AS (
    SELECT
        tqp.QUERY_HASH,
        tqp.TABLE_ID,
        SUM(tqp.PARTITIONS_SCANNED) AS table_partitions_scanned
    FROM ADMIN_DB.ACCOUNT_USAGE.TABLE_QUERY_PRUNING_HISTORY tqp, cfg
    WHERE tqp.INTERVAL_START_TIME >= DATEADD('day', -cfg.lookback_days, CURRENT_TIMESTAMP())
    GROUP BY 1, 2
),
query_totals AS (
    SELECT QUERY_HASH, SUM(table_partitions_scanned) AS total_partitions_all_tables
    FROM per_query_table
    GROUP BY 1
),
query_credits AS (
    SELECT QUERY_HASH, SUM(CREDITS_ATTRIBUTED_COMPUTE) AS total_credits
    FROM ADMIN_DB.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY qah, cfg
    WHERE qah.START_TIME >= DATEADD('day', -cfg.lookback_days, CURRENT_TIMESTAMP())
    GROUP BY 1
)
SELECT
    pqt.TABLE_ID,
    ROUND(SUM(qc.total_credits * (pqt.table_partitions_scanned / NULLIF(qt.total_partitions_all_tables, 0))), 4) AS proportional_credits
FROM per_query_table pqt
JOIN query_totals qt ON pqt.QUERY_HASH = qt.QUERY_HASH
JOIN query_credits qc ON pqt.QUERY_HASH = qc.QUERY_HASH
GROUP BY 1
;


-- ############################################################################
-- STEP 3: COLUMN FILTER ANALYSIS
-- Identifies top 3 filter/join columns per table for clustering key recommendation.
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_STEP3_COLUMN_FILTERS AS
WITH cfg AS (
    SELECT MAX(CASE WHEN PARAM_NAME = 'LOOKBACK_DAYS' THEN PARAM_VALUE END) AS lookback_days
    FROM ADMIN_DB.DUMMY.CKR_CONFIG
),
candidates AS (
    SELECT TABLE_ID FROM ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS
),
ranked AS (
    SELECT
        c.DATABASE_NAME,
        c.SCHEMA_NAME,
        c.TABLE_NAME,
        c.TABLE_ID,
        c.COLUMN_NAME,
        c.ACCESS_TYPE,
        SUM(c.NUM_QUERIES) AS filter_query_count,
        SUM(c.PARTITIONS_SCANNED) AS col_partitions_scanned,
        SUM(c.PARTITIONS_PRUNED) AS col_partitions_pruned,
        SUM(c.AGGREGATE_QUERY_ELAPSED_TIME) AS col_total_elapsed_ms,
        CASE WHEN SUM(c.PARTITIONS_SCANNED) + SUM(c.PARTITIONS_PRUNED) > 0
            THEN ROUND(SUM(c.PARTITIONS_PRUNED) * 100.0 / (SUM(c.PARTITIONS_SCANNED) + SUM(c.PARTITIONS_PRUNED)), 2)
            ELSE 0 END AS col_pruning_pct,
        -- Cost-weighted rank: WHERE gets full weight, JOIN gets 0.2x
        -- Uses elapsed time (not query count) so heavy queries dominate
        ROW_NUMBER() OVER (
            PARTITION BY c.TABLE_ID
            ORDER BY SUM(
                CASE WHEN c.ACCESS_TYPE = 'WHERE' THEN c.AGGREGATE_QUERY_ELAPSED_TIME * 1.0
                     WHEN c.ACCESS_TYPE = 'JOIN'  THEN c.AGGREGATE_QUERY_ELAPSED_TIME * 0.2
                     ELSE 0 END
            ) DESC
        ) AS col_rank
    FROM ADMIN_DB.ACCOUNT_USAGE.COLUMN_QUERY_PRUNING_HISTORY c
    JOIN candidates cand ON c.TABLE_ID = cand.TABLE_ID
    CROSS JOIN cfg
    WHERE c.INTERVAL_START_TIME >= DATEADD('day', -cfg.lookback_days, CURRENT_TIMESTAMP())
      AND c.ACCESS_TYPE IN ('WHERE', 'JOIN')
    GROUP BY 1, 2, 3, 4, 5, 6
)
SELECT *
FROM ranked
WHERE col_rank <= 3
;


-- ############################################################################
-- STEP 3B: WHERE-ONLY HEAVY QUERY FILTER ANALYSIS
-- Identifies the top 5 most expensive columns used in WHERE predicates per table.
-- This is the PRIMARY source for key selection (Step 7) since WHERE predicates
-- directly benefit from clustering, while JOINs benefit minimally.
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_STEP3B_HEAVY_QUERY_FILTERS AS
WITH cfg AS (
    SELECT MAX(CASE WHEN PARAM_NAME = 'LOOKBACK_DAYS' THEN PARAM_VALUE END) AS lookback_days
    FROM ADMIN_DB.DUMMY.CKR_CONFIG
),
where_columns AS (
    SELECT
        c.TABLE_ID,
        c.DATABASE_NAME,
        c.SCHEMA_NAME,
        c.TABLE_NAME,
        c.COLUMN_NAME,
        SUM(c.AGGREGATE_QUERY_ELAPSED_TIME) AS total_elapsed_ms,
        SUM(c.NUM_QUERIES) AS query_count,
        SUM(c.PARTITIONS_SCANNED) AS partitions_scanned,
        SUM(c.PARTITIONS_PRUNED) AS partitions_pruned,
        CASE WHEN SUM(c.PARTITIONS_SCANNED) + SUM(c.PARTITIONS_PRUNED) > 0
            THEN ROUND(SUM(c.PARTITIONS_PRUNED) * 100.0 / (SUM(c.PARTITIONS_SCANNED) + SUM(c.PARTITIONS_PRUNED)), 2)
            ELSE 0 END AS col_pruning_pct,
        ROW_NUMBER() OVER (
            PARTITION BY c.TABLE_ID
            ORDER BY SUM(c.AGGREGATE_QUERY_ELAPSED_TIME) DESC
        ) AS cost_rank
    FROM ADMIN_DB.ACCOUNT_USAGE.COLUMN_QUERY_PRUNING_HISTORY c
    CROSS JOIN cfg
    WHERE c.INTERVAL_START_TIME >= DATEADD('day', -cfg.lookback_days, CURRENT_TIMESTAMP())
      AND c.ACCESS_TYPE = 'WHERE'   -- WHERE predicates ONLY
      AND c.TABLE_ID IN (SELECT TABLE_ID FROM ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS)
    GROUP BY 1, 2, 3, 4, 5
)
SELECT * FROM where_columns WHERE cost_rank <= 5
;



-- ############################################################################
-- STEP 4: DML CHURN DETECTION
-- and QUERY_HISTORY (for TRUNCATE_TABLE query type)
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_STEP4_DML_PATTERNS AS
WITH cfg AS (
    SELECT MAX(CASE WHEN PARAM_NAME = 'LOOKBACK_DAYS' THEN PARAM_VALUE END) AS lookback_days
    FROM ADMIN_DB.DUMMY.CKR_CONFIG
),
candidates AS (
    SELECT DATABASE_NAME, SCHEMA_NAME, TABLE_NAME, TABLE_ID
    FROM ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS
),
dml_stats AS (
    SELECT
        d.DATABASE_NAME,
        d.SCHEMA_NAME,
        d.TABLE_NAME,
        d.TABLE_ID,
        COUNT(*) AS dml_operations,
        SUM(d.ROWS_ADDED) AS total_rows_added,
        SUM(d.ROWS_REMOVED) AS total_rows_removed,
        MAX(d.ROWS_REMOVED) AS max_rows_removed_single_op,
        COUNT(CASE WHEN d.ROWS_REMOVED > 1000000 THEN 1 END) AS bulk_delete_ops,
        COUNT(CASE WHEN d.ROWS_ADDED > 1000000 AND d.ROWS_REMOVED > 1000000 THEN 1 END) AS reload_pattern_ops
    FROM ADMIN_DB.ACCOUNT_USAGE.TABLE_DML_HISTORY d
    JOIN candidates c ON d.TABLE_ID = c.TABLE_ID
    CROSS JOIN cfg
    WHERE d.START_TIME >= DATEADD('day', -cfg.lookback_days, CURRENT_TIMESTAMP())
    GROUP BY 1, 2, 3, 4
),
truncate_counts AS (
    SELECT
        qh.DATABASE_NAME,
        qh.SCHEMA_NAME,
        COUNT(*) AS truncate_count
    FROM ADMIN_DB.ACCOUNT_USAGE.QUERY_HISTORY qh
    CROSS JOIN cfg
    WHERE qh.START_TIME >= DATEADD('day', -cfg.lookback_days, CURRENT_TIMESTAMP())
      AND qh.QUERY_TYPE = 'TRUNCATE_TABLE'
      AND qh.EXECUTION_STATUS = 'SUCCESS'
      AND (qh.DATABASE_NAME, qh.SCHEMA_NAME) IN (SELECT DATABASE_NAME, SCHEMA_NAME FROM candidates)
    GROUP BY 1, 2
)
SELECT
    c.DATABASE_NAME,
    c.SCHEMA_NAME,
    c.TABLE_NAME,
    c.TABLE_ID,
    COALESCE(ds.dml_operations, 0) AS dml_operations,
    COALESCE(ds.total_rows_added, 0) AS total_rows_added,
    COALESCE(ds.total_rows_removed, 0) AS total_rows_removed,
    COALESCE(ds.max_rows_removed_single_op, 0) AS max_rows_removed_single_op,
    COALESCE(ds.bulk_delete_ops, 0) AS bulk_delete_ops,
    COALESCE(ds.reload_pattern_ops, 0) AS reload_pattern_ops,
    COALESCE(tc.truncate_count, 0) AS schema_truncate_count
FROM candidates c
LEFT JOIN dml_stats ds ON c.TABLE_ID = ds.TABLE_ID
LEFT JOIN truncate_counts tc ON c.DATABASE_NAME = tc.DATABASE_NAME AND c.SCHEMA_NAME = tc.SCHEMA_NAME
;


-- ############################################################################
-- STEP 5: TABLE METADATA & EXISTING CLUSTERING KEYS
-- Gets row counts, sizes, existing clustering keys, table types
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_STEP5_TABLE_METADATA AS
SELECT
    t.TABLE_CATALOG AS DATABASE_NAME,
    t.TABLE_SCHEMA AS SCHEMA_NAME,
    t.TABLE_NAME,
    t.TABLE_TYPE,
    t.CLUSTERING_KEY,
    t.ROW_COUNT,
    t.BYTES,
    ROUND(t.BYTES / 1073741824.0, 2) AS SIZE_GB
FROM SNOWFLAKE.ACCOUNT_USAGE.TABLES t
WHERE t.DELETED IS NULL
  AND (t.TABLE_CATALOG, t.TABLE_SCHEMA, t.TABLE_NAME) IN (
    SELECT DATABASE_NAME, SCHEMA_NAME, TABLE_NAME
    FROM ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS
  )
;


-- ############################################################################
-- STEP 6: ELIMINATION RULES & CLASSIFICATION
-- Applies all elimination rules and classifies each table
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_STEP6_ELIMINATIONS AS
WITH cfg AS (
    SELECT
        MAX(CASE WHEN PARAM_NAME = 'MIN_TABLE_BYTES' THEN PARAM_VALUE END) AS min_bytes,
        MAX(CASE WHEN PARAM_NAME = 'TRUNCATE_THRESHOLD' THEN PARAM_VALUE END) AS truncate_threshold,
        MAX(CASE WHEN PARAM_NAME = 'RELOAD_ROW_THRESHOLD' THEN PARAM_VALUE END) AS reload_threshold,
        MAX(CASE WHEN PARAM_NAME = 'BULK_DELETE_OPS_THRESHOLD' THEN PARAM_VALUE END) AS bulk_delete_threshold
    FROM ADMIN_DB.DUMMY.CKR_CONFIG
),
top_col_check AS (
    SELECT
        TABLE_ID,
        MAX(CASE WHEN col_rank = 1 THEN COLUMN_NAME END) AS top_col_1,
        MAX(CASE WHEN col_rank = 2 THEN COLUMN_NAME END) AS top_col_2,
        MAX(CASE WHEN col_rank = 1 AND (COLUMN_NAME LIKE 'RECORD_%' OR COLUMN_NAME LIKE 'VARIANT_%' OR COLUMN_NAME LIKE '%CONTENT%' OR COLUMN_NAME LIKE '%METADATA%') THEN 1 ELSE 0 END) AS is_variant_filter
    FROM ADMIN_DB.DUMMY.CKR_STEP3_COLUMN_FILTERS
    GROUP BY 1
)
SELECT
    s1.DATABASE_NAME,
    s1.SCHEMA_NAME,
    s1.TABLE_NAME,
    s1.TABLE_ID,
    COALESCE(m.CLUSTERING_KEY, '') AS existing_clustering_key,
    COALESCE(m.ROW_COUNT, 0) AS row_count,
    COALESCE(m.BYTES, 0) AS table_bytes,
    COALESCE(m.SIZE_GB, 0) AS size_gb,
    COALESCE(d.bulk_delete_ops, 0) AS bulk_delete_ops,
    COALESCE(d.reload_pattern_ops, 0) AS reload_pattern_ops,
    COALESCE(d.max_rows_removed_single_op, 0) AS max_rows_removed,
    COALESCE(tc.is_variant_filter, 0) AS is_variant_filter,
    CASE
        WHEN COALESCE(m.CLUSTERING_KEY, '') != ''
            THEN 'ALREADY_CLUSTERED'
        WHEN COALESCE(m.BYTES, 0) < cfg.min_bytes
            THEN 'TOO_SMALL'
        WHEN s1.DATABASE_NAME = 'ADMIN_DB' AND s1.SCHEMA_NAME = 'ACCOUNT_USAGE'
            THEN 'SYSTEM_TABLE'
        WHEN COALESCE(tc.is_variant_filter, 0) = 1
            THEN 'VARIANT_FILTER'
        -- Staging/intermediate tables: volatile by design, clustering destroyed each load cycle
        WHEN RLIKE(s1.TABLE_NAME, '.*(_(STG|STG1|STG2|STG3|STAGE|INTM|INTERIM|TMP|TEMP)(_[0-9]+)?)$', 'i')
            THEN 'STAGING_TABLE'
        -- Dynamic Tables: clustering keys cannot be applied (managed by Snowflake refresh)
        WHEN s1.TABLE_NAME LIKE 'DT\\_%' ESCAPE '\\'
            THEN 'DYNAMIC_TABLE'
        WHEN COALESCE(d.reload_pattern_ops, 0) >= cfg.truncate_threshold
            THEN 'TRUNCATE_RELOAD'
        -- Only flag as TRUNCATE_RELOAD if bulk-delete of >50% rows happened MORE THAN ONCE
        -- A single occurrence is treated as a one-time event (migration, data fix), not periodic
        WHEN COALESCE(d.reload_pattern_ops, 0) > 1
             AND COALESCE(d.max_rows_removed_single_op, 0) > 0
             AND COALESCE(m.ROW_COUNT, 1) > 0
             AND (d.max_rows_removed_single_op::FLOAT / m.ROW_COUNT::FLOAT) > cfg.reload_threshold
            THEN 'TRUNCATE_RELOAD'
        WHEN COALESCE(d.bulk_delete_ops, 0) >= cfg.bulk_delete_threshold
            THEN 'HIGH_CHURN'
        WHEN m.TABLE_TYPE = 'EXTERNAL TABLE'
            THEN 'EXTERNAL_TABLE'
        ELSE 'CANDIDATE'
    END AS classification,
    CASE
        WHEN COALESCE(m.CLUSTERING_KEY, '') != ''
            THEN 'Has clustering key: ' || m.CLUSTERING_KEY
        WHEN COALESCE(m.BYTES, 0) < cfg.min_bytes
            THEN 'Table too small (' || ROUND(m.BYTES/1048576.0,0) || ' MB). Clustering overhead exceeds benefit.'
        WHEN s1.DATABASE_NAME = 'ADMIN_DB' AND s1.SCHEMA_NAME = 'ACCOUNT_USAGE'
            THEN 'System/admin monitoring table - not a user workload.'
        WHEN COALESCE(tc.is_variant_filter, 0) = 1
            THEN 'Filters on VARIANT/semi-structured columns. Use Search Optimization Service instead.'
        WHEN RLIKE(s1.TABLE_NAME, '.*(_(STG|STG1|STG2|STG3|STAGE|INTM|INTERIM|TMP|TEMP)(_[0-9]+)?)$', 'i')
            THEN 'Staging/intermediate table (name ends with _STG/_STAGE/_INTM/_TMP). Clustering destroyed on each load cycle.'
        WHEN s1.TABLE_NAME LIKE 'DT\\_%' ESCAPE '\\'
            THEN 'Dynamic Table (DT_ prefix). Clustering keys cannot be applied to Dynamic Tables - they are managed by Snowflake automatic refresh.'
        WHEN COALESCE(d.reload_pattern_ops, 0) >= cfg.truncate_threshold
            THEN 'TRUNCATE+RELOAD pattern (' || d.reload_pattern_ops || ' full reload ops). Clustering destroyed every cycle.'
        WHEN COALESCE(d.reload_pattern_ops, 0) > 1
             AND COALESCE(d.max_rows_removed_single_op, 0) > 0
             AND COALESCE(m.ROW_COUNT, 1) > 0
             AND (d.max_rows_removed_single_op::FLOAT / m.ROW_COUNT::FLOAT) > cfg.reload_threshold
            THEN 'Periodic bulk reload (' || d.reload_pattern_ops || ' ops removing >' || ROUND(cfg.reload_threshold*100,0) || '% of rows). Clustering destroyed each cycle.'
        WHEN COALESCE(d.bulk_delete_ops, 0) >= cfg.bulk_delete_threshold
            THEN 'High churn: ' || d.bulk_delete_ops || ' bulk delete operations (>1M rows each). Clustering maintenance cost too high.'
        WHEN m.TABLE_TYPE = 'EXTERNAL TABLE'
            THEN 'External table - cannot apply clustering keys.'
        ELSE 'Qualifies for clustering key recommendation.'
    END AS elimination_reason
FROM ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS s1
CROSS JOIN cfg
LEFT JOIN ADMIN_DB.DUMMY.CKR_STEP5_TABLE_METADATA m
    ON s1.DATABASE_NAME = m.DATABASE_NAME AND s1.SCHEMA_NAME = m.SCHEMA_NAME AND s1.TABLE_NAME = m.TABLE_NAME
LEFT JOIN ADMIN_DB.DUMMY.CKR_STEP4_DML_PATTERNS d
    ON s1.TABLE_ID = d.TABLE_ID
LEFT JOIN top_col_check tc
    ON s1.TABLE_ID = tc.TABLE_ID
;


-- ############################################################################
-- STEP 7: FINAL SCORED RECOMMENDATIONS
-- Combines all steps into a single scored, ranked output
-- ############################################################################
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS AS
WITH cfg AS (
    SELECT
        MAX(CASE WHEN PARAM_NAME = 'SAFETY_FACTOR' THEN PARAM_VALUE END) AS safety_factor,
        MAX(CASE WHEN PARAM_NAME = 'CREDIT_RATE_USD' THEN PARAM_VALUE END) AS credit_rate,
        MAX(CASE WHEN PARAM_NAME = 'TOP_N' THEN PARAM_VALUE END) AS top_n
    FROM ADMIN_DB.DUMMY.CKR_CONFIG
),
recommended_keys AS (
    -- PRIMARY source: Step 3B (WHERE-only, cost-ranked by elapsed time)
    -- FALLBACK: Step 3 (WHERE+JOIN weighted) if no WHERE columns exist for a table
    SELECT
        TABLE_ID,
        MAX(CASE WHEN dedup_rank = 1 THEN COLUMN_NAME END) AS key_col_1,
        MAX(CASE WHEN dedup_rank = 2 THEN COLUMN_NAME END) AS key_col_2,
        MAX(CASE WHEN dedup_rank = 3 THEN COLUMN_NAME END) AS key_col_3,
        MAX(CASE WHEN dedup_rank = 1 THEN query_count END) AS key1_query_count,
        MAX(CASE WHEN dedup_rank = 1 THEN col_pruning_pct END) AS key1_current_prune_pct,
        MAX(CASE WHEN dedup_rank = 2 THEN query_count END) AS key2_query_count,
        MAX(CASE WHEN dedup_rank = 2 THEN col_pruning_pct END) AS key2_current_prune_pct
    FROM (
        -- Prefer Step 3B WHERE-only columns (primary)
        SELECT TABLE_ID, COLUMN_NAME, query_count, col_pruning_pct, total_elapsed_ms,
               ROW_NUMBER() OVER (PARTITION BY TABLE_ID ORDER BY total_elapsed_ms DESC) AS dedup_rank
        FROM ADMIN_DB.DUMMY.CKR_STEP3B_HEAVY_QUERY_FILTERS
        
        UNION ALL
        
        -- Fallback to Step 3 (weighted WHERE+JOIN) for tables without WHERE-only data
        SELECT TABLE_ID, COLUMN_NAME, 
               SUM(filter_query_count) AS query_count, 
               AVG(col_pruning_pct) AS col_pruning_pct,
               SUM(col_total_elapsed_ms) AS total_elapsed_ms,
               ROW_NUMBER() OVER (PARTITION BY TABLE_ID ORDER BY SUM(col_total_elapsed_ms) DESC) AS dedup_rank
        FROM ADMIN_DB.DUMMY.CKR_STEP3_COLUMN_FILTERS
        WHERE TABLE_ID NOT IN (SELECT DISTINCT TABLE_ID FROM ADMIN_DB.DUMMY.CKR_STEP3B_HEAVY_QUERY_FILTERS)
        GROUP BY TABLE_ID, COLUMN_NAME
    )
    WHERE dedup_rank <= 3
    GROUP BY TABLE_ID
),
scored AS (
    SELECT
        e.DATABASE_NAME,
        e.SCHEMA_NAME,
        e.TABLE_NAME,
        e.TABLE_ID,
        e.classification,
        e.elimination_reason,
        e.existing_clustering_key,
        e.row_count,
        e.size_gb,
        s1.total_scans,
        s1.total_queries,
        s1.partitions_scanned,
        s1.current_pruning_pct,
        s1.total_elapsed_sec,
        ROUND(COALESCE(ca.proportional_credits, 0), 2) AS attributed_credits_30d,
        ROUND((1 - s1.current_pruning_pct / 100.0) * cfg.safety_factor * COALESCE(ca.proportional_credits, 0), 2) AS est_credit_savings,
        ROUND((1 - s1.current_pruning_pct / 100.0) * cfg.safety_factor * COALESCE(ca.proportional_credits, 0) * cfg.credit_rate, 2) AS est_cost_savings_usd,
        ROUND((1 - s1.current_pruning_pct / 100.0) * cfg.safety_factor * s1.total_elapsed_sec, 0) AS est_time_savings_sec,
        rk.key_col_1,
        rk.key_col_2,
        rk.key_col_3,
        rk.key1_query_count,
        rk.key1_current_prune_pct,
        rk.key2_query_count,
        rk.key2_current_prune_pct,
        CASE WHEN rk.key_col_2 IS NOT NULL
            THEN '(' || rk.key_col_1 || ', ' || rk.key_col_2 || ')'
            ELSE '(' || COALESCE(rk.key_col_1, 'N/A') || ')'
        END AS recommended_cluster_by,
        CASE WHEN e.classification = 'CANDIDATE' AND rk.key_col_1 IS NOT NULL
            THEN 'ALTER TABLE ' || e.DATABASE_NAME || '.' || e.SCHEMA_NAME || '.' || e.TABLE_NAME
                 || ' CLUSTER BY ' ||
                 CASE WHEN rk.key_col_2 IS NOT NULL
                     THEN '(' || rk.key_col_1 || ', ' || rk.key_col_2 || ');'
                     ELSE '(' || rk.key_col_1 || ');'
                 END
            ELSE NULL
        END AS alter_statement
    FROM ADMIN_DB.DUMMY.CKR_STEP6_ELIMINATIONS e
    JOIN ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS s1 ON e.TABLE_ID = s1.TABLE_ID
    LEFT JOIN ADMIN_DB.DUMMY.CKR_STEP2_CREDIT_ATTRIBUTION ca ON e.TABLE_ID = ca.TABLE_ID
    LEFT JOIN recommended_keys rk ON e.TABLE_ID = rk.TABLE_ID
    CROSS JOIN cfg
)
SELECT
    ROW_NUMBER() OVER (ORDER BY
        CASE WHEN classification = 'CANDIDATE' THEN 0 ELSE 1 END,
        est_credit_savings DESC NULLS LAST
    ) AS overall_rank,
    CASE WHEN classification = 'CANDIDATE'
        THEN ROW_NUMBER() OVER (
            PARTITION BY CASE WHEN classification = 'CANDIDATE' THEN 1 ELSE 0 END
            ORDER BY est_credit_savings DESC NULLS LAST
        )
        ELSE NULL
    END AS recommendation_rank,
    *
FROM scored
ORDER BY overall_rank
;


-- ############################################################################
-- STEP 8: SUMMARY VIEWS (for easy consumption)
-- ############################################################################

-- 8A: Final actionable recommendations (CANDIDATE tables only)
-- Enriched with DML stats, filter query counts, and annualized savings for CoCo validation
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_FINAL_RECOMMENDATIONS AS
WITH top_filters AS (
    -- Aggregate top filter columns into a single field per table
    SELECT
        TABLE_ID,
        LISTAGG(
            COLUMN_NAME || ' (' || ACCESS_TYPE || ', ' || filter_query_count || ' queries, prune=' || col_pruning_pct || '%)',
            ' | '
        ) WITHIN GROUP (ORDER BY col_rank) AS top_filter_columns_detail
    FROM ADMIN_DB.DUMMY.CKR_STEP3_COLUMN_FILTERS
    WHERE col_rank <= 3
    GROUP BY TABLE_ID
)
SELECT
    r.recommendation_rank AS RANK,
    r.DATABASE_NAME,
    r.SCHEMA_NAME,
    r.TABLE_NAME,
    r.DATABASE_NAME || '.' || r.SCHEMA_NAME || '.' || r.TABLE_NAME AS FULL_TABLE_NAME,
    r.TABLE_ID,
    r.row_count,
    r.size_gb,
    r.total_scans,
    r.total_queries,
    r.partitions_scanned,
    r.current_pruning_pct AS prune_pct,
    r.total_elapsed_sec,
    r.attributed_credits_30d AS credits_30d,
    r.est_credit_savings,
    r.est_cost_savings_usd AS est_cost_savings_usd_30d,
    r.est_time_savings_sec,
    ROUND(r.est_time_savings_sec * 12 / 3600.0, 1) AS est_annual_hours_saved,
    -- Annual savings = credit cost savings annualized (time savings is proportional, not additive)
    ROUND(r.est_cost_savings_usd * 12, 2) AS est_annual_savings_usd,
    -- Clustering key columns and their query stats
    r.key_col_1,
    r.key_col_2,
    r.key_col_3,
    r.key1_query_count,
    r.key1_current_prune_pct,
    r.key2_query_count,
    r.key2_current_prune_pct,
    r.recommended_cluster_by,
    r.alter_statement,
    -- Top filter columns aggregate for CoCo validation context
    tf.top_filter_columns_detail AS TOP_FILTER_COLUMNS,
    -- DML/MERGE risk metrics
    COALESCE(d.dml_operations, 0) AS dml_operations_30d,
    COALESCE(d.total_rows_added, 0) AS rows_added_30d,
    COALESCE(d.total_rows_removed, 0) AS rows_removed_30d,
    COALESCE(d.bulk_delete_ops, 0) AS bulk_delete_ops,
    COALESCE(d.reload_pattern_ops, 0) AS reload_pattern_ops,
    -- DML pattern classification for risk assessment
    CASE
        WHEN COALESCE(d.dml_operations, 0) = 0 THEN 'NO_DML'
        WHEN COALESCE(d.total_rows_removed, 0) = 0 THEN 'INSERT_ONLY'
        WHEN COALESCE(d.total_rows_removed, 0) > 0
             AND COALESCE(d.total_rows_added, 0) > COALESCE(d.total_rows_removed, 0) * 0.8
             AND COALESCE(d.total_rows_removed, 0) > COALESCE(d.total_rows_added, 0) * 0.8
            THEN 'UPSERT_HEAVY'
        WHEN COALESCE(d.total_rows_removed, 0) > COALESCE(d.total_rows_added, 0)
            THEN 'DELETE_HEAVY'
        ELSE 'MIXED_DML'
    END AS dml_pattern_type
FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS r
LEFT JOIN ADMIN_DB.DUMMY.CKR_STEP4_DML_PATTERNS d ON r.TABLE_ID = d.TABLE_ID
LEFT JOIN top_filters tf ON r.TABLE_ID = tf.TABLE_ID
WHERE r.classification = 'CANDIDATE'
  AND r.recommendation_rank <= (SELECT PARAM_VALUE FROM ADMIN_DB.DUMMY.CKR_CONFIG WHERE PARAM_NAME = 'TOP_N')
ORDER BY r.recommendation_rank
;

-- 8B: Eliminated tables with reasons
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_ELIMINATED_TABLES AS
SELECT
    DATABASE_NAME,
    SCHEMA_NAME,
    TABLE_NAME,
    classification,
    elimination_reason,
    existing_clustering_key,
    row_count,
    size_gb,
    attributed_credits_30d AS credits_30d,
    est_credit_savings AS would_have_saved_credits,
    est_cost_savings_usd AS would_have_saved_usd
FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS
WHERE classification != 'CANDIDATE'
ORDER BY est_credit_savings DESC NULLS LAST
;

-- 8C: Executive summary
CREATE OR REPLACE TRANSIENT TABLE ADMIN_DB.DUMMY.CKR_EXECUTIVE_SUMMARY AS
SELECT
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS) AS total_candidates_evaluated,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification = 'CANDIDATE') AS actionable_recommendations,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification != 'CANDIDATE') AS eliminated_tables,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification = 'ALREADY_CLUSTERED') AS already_clustered,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification = 'TOO_SMALL') AS too_small,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification = 'TRUNCATE_RELOAD') AS truncate_reload,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification = 'HIGH_CHURN') AS high_churn,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification = 'VARIANT_FILTER') AS variant_filter,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification = 'SYSTEM_TABLE') AS system_table,
    (SELECT COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS WHERE classification = 'STAGING_TABLE') AS staging_table,
    (SELECT ROUND(SUM(est_credit_savings), 0) FROM ADMIN_DB.DUMMY.CKR_FINAL_RECOMMENDATIONS) AS total_est_credit_savings,
    (SELECT ROUND(SUM(est_annual_savings_usd), 0) FROM ADMIN_DB.DUMMY.CKR_FINAL_RECOMMENDATIONS) AS total_est_cost_savings_usd,
    (SELECT ROUND(SUM(est_time_savings_sec), 0) FROM ADMIN_DB.DUMMY.CKR_FINAL_RECOMMENDATIONS) AS total_est_time_savings_sec,
    CURRENT_TIMESTAMP() AS analysis_timestamp,
    (SELECT PARAM_VALUE FROM ADMIN_DB.DUMMY.CKR_CONFIG WHERE PARAM_NAME = 'LOOKBACK_DAYS') AS lookback_days,
    (SELECT PARAM_VALUE FROM ADMIN_DB.DUMMY.CKR_CONFIG WHERE PARAM_NAME = 'CREDIT_RATE_USD') AS credit_rate_usd
;


-- ############################################################################
-- VERIFICATION QUERIES (run after execution to review results)
-- ############################################################################

-- View executive summary
SELECT * FROM ADMIN_DB.DUMMY.CKR_EXECUTIVE_SUMMARY;

-- View top 50 recommendations
SELECT * FROM ADMIN_DB.DUMMY.CKR_FINAL_RECOMMENDATIONS ORDER BY RANK;

-- View eliminated tables
SELECT * FROM ADMIN_DB.DUMMY.CKR_ELIMINATED_TABLES ORDER BY would_have_saved_credits DESC;

-- View intermediate step row counts for audit
SELECT 'CKR_CONFIG' AS step_name, COUNT(*) AS row_cnt FROM ADMIN_DB.DUMMY.CKR_CONFIG
UNION ALL SELECT 'CKR_STEP1_TABLE_SCANS', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS
UNION ALL SELECT 'CKR_STEP2_CREDIT_ATTRIBUTION', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP2_CREDIT_ATTRIBUTION
UNION ALL SELECT 'CKR_STEP3_COLUMN_FILTERS', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP3_COLUMN_FILTERS
UNION ALL SELECT 'CKR_STEP4_DML_PATTERNS', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP4_DML_PATTERNS
UNION ALL SELECT 'CKR_STEP5_TABLE_METADATA', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP5_TABLE_METADATA
UNION ALL SELECT 'CKR_STEP6_ELIMINATIONS', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP6_ELIMINATIONS
UNION ALL SELECT 'CKR_STEP7_FINAL_RECOMMENDATIONS', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_STEP7_FINAL_RECOMMENDATIONS
UNION ALL SELECT 'CKR_FINAL_RECOMMENDATIONS', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_FINAL_RECOMMENDATIONS
UNION ALL SELECT 'CKR_ELIMINATED_TABLES', COUNT(*) FROM ADMIN_DB.DUMMY.CKR_ELIMINATED_TABLES;
