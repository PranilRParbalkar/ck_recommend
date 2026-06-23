-- ============================================================================
-- CLUSTERING KEY VALIDATION ENGINE
-- ============================================================================
-- Takes output from ClusteringKeyRec.sql (CKR_FINAL_RECOMMENDATIONS) and
-- inserts into the validation history table with a RUN_DATE column.
--
-- Each pipeline run APPENDS to the table (history is preserved).
-- Use RUN_DATE to filter for the latest run or compare across runs.
--
-- All validation logic (cardinality, timestamps, CoCo AI analysis) is
-- performed by the Python script: validate_with_coco.py
--
-- Results stored in ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS
-- ============================================================================
-- PREREQUISITE: Run ClusteringKeyRec.sql first to populate CKR_FINAL_RECOMMENDATIONS
-- ============================================================================


-- ############################################################################
-- STEP V1: CREATE TABLE IF NOT EXISTS (preserves history across runs)
-- ############################################################################
CREATE TABLE IF NOT EXISTS ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS (
    BATCH_ID                VARCHAR(14)     NOT NULL,
    RUN_DATE                TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    RANK                    NUMBER,
    DATABASE_NAME           VARCHAR,
    SCHEMA_NAME             VARCHAR,
    TABLE_NAME              VARCHAR,
    FULL_TABLE_NAME         VARCHAR,
    TABLE_ID                NUMBER,
    ROW_COUNT               NUMBER,
    SIZE_GB                 FLOAT,
    TOTAL_SCANS             NUMBER,
    TOTAL_QUERIES           NUMBER,
    PARTITIONS_SCANNED      NUMBER,
    PRUNE_PCT               FLOAT,
    TOTAL_ELAPSED_SEC       NUMBER,
    CREDITS_30D             FLOAT,
    EST_CREDIT_SAVINGS      FLOAT,
    EST_COST_SAVINGS_USD_30D FLOAT,
    EST_TIME_SAVINGS_SEC    NUMBER,
    EST_ANNUAL_HOURS_SAVED  FLOAT,
    EST_ANNUAL_SAVINGS_USD  FLOAT,
    KEY_COL_1               VARCHAR,
    KEY_COL_2               VARCHAR,
    KEY_COL_3               VARCHAR,
    KEY1_QUERY_COUNT        NUMBER,
    KEY1_CURRENT_PRUNE_PCT  FLOAT,
    KEY2_QUERY_COUNT        NUMBER,
    KEY2_CURRENT_PRUNE_PCT  FLOAT,
    RECOMMENDED_CLUSTER_BY  VARCHAR,
    ALTER_STATEMENT         VARCHAR,
    TOP_FILTER_COLUMNS      VARCHAR,
    DML_OPERATIONS_30D      NUMBER,
    ROWS_ADDED_30D          NUMBER,
    ROWS_REMOVED_30D        NUMBER,
    BULK_DELETE_OPS         NUMBER,
    RELOAD_PATTERN_OPS      NUMBER,
    DML_PATTERN_TYPE        VARCHAR,
    -- Validation columns
    DETERMINISTIC_STATUS    VARCHAR(50),
    DETERMINISTIC_NOTES     VARCHAR(16777216),
    COCO_STATUS             VARCHAR(50),
    COCO_NOTES              VARCHAR(16777216),
    FINAL_VERDICT           VARCHAR(16777216),
    FINAL_CLUSTERING_KEY    VARCHAR(500),
    FINAL_ALTER_STATEMENT   VARCHAR(1000),
    VERDICT_REASON          VARCHAR(16777216),
    MERGE_MODIFICATION      VARCHAR(16777216),
    VALIDATED_AT            TIMESTAMP
);


-- Add MERGE_MODIFICATION column if not exists (for tables created before this update)
ALTER TABLE ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS ADD COLUMN IF NOT EXISTS MERGE_MODIFICATION VARCHAR(16777216);

-- ############################################################################
-- STEP V2: INSERT CURRENT RUN (append with RUN_DATE = now)
-- ############################################################################
INSERT INTO ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS (
    BATCH_ID, RUN_DATE,
    RANK, DATABASE_NAME, SCHEMA_NAME, TABLE_NAME, FULL_TABLE_NAME, TABLE_ID,
    ROW_COUNT, SIZE_GB, TOTAL_SCANS, TOTAL_QUERIES, PARTITIONS_SCANNED,
    PRUNE_PCT, TOTAL_ELAPSED_SEC, CREDITS_30D, EST_CREDIT_SAVINGS,
    EST_COST_SAVINGS_USD_30D, EST_TIME_SAVINGS_SEC, EST_ANNUAL_HOURS_SAVED,
    EST_ANNUAL_SAVINGS_USD,
    KEY_COL_1, KEY_COL_2, KEY_COL_3,
    KEY1_QUERY_COUNT, KEY1_CURRENT_PRUNE_PCT, KEY2_QUERY_COUNT, KEY2_CURRENT_PRUNE_PCT,
    RECOMMENDED_CLUSTER_BY, ALTER_STATEMENT, TOP_FILTER_COLUMNS,
    DML_OPERATIONS_30D, ROWS_ADDED_30D, ROWS_REMOVED_30D, BULK_DELETE_OPS,
    RELOAD_PATTERN_OPS, DML_PATTERN_TYPE
)
SELECT
    TO_CHAR(CURRENT_TIMESTAMP(), 'YYYYMMDDHH24MISS') AS BATCH_ID,
    CURRENT_TIMESTAMP() AS RUN_DATE,
    r.RANK, r.DATABASE_NAME, r.SCHEMA_NAME, r.TABLE_NAME, r.FULL_TABLE_NAME, r.TABLE_ID,
    r.ROW_COUNT, r.SIZE_GB, r.TOTAL_SCANS, r.TOTAL_QUERIES, r.PARTITIONS_SCANNED,
    r.PRUNE_PCT, r.TOTAL_ELAPSED_SEC, r.CREDITS_30D, r.EST_CREDIT_SAVINGS,
    r.EST_COST_SAVINGS_USD_30D, r.EST_TIME_SAVINGS_SEC, r.EST_ANNUAL_HOURS_SAVED,
    r.EST_ANNUAL_SAVINGS_USD,
    r.KEY_COL_1, r.KEY_COL_2, r.KEY_COL_3,
    r.KEY1_QUERY_COUNT, r.KEY1_CURRENT_PRUNE_PCT, r.KEY2_QUERY_COUNT, r.KEY2_CURRENT_PRUNE_PCT,
    r.RECOMMENDED_CLUSTER_BY, r.ALTER_STATEMENT, r.TOP_FILTER_COLUMNS,
    r.DML_OPERATIONS_30D, r.ROWS_ADDED_30D, r.ROWS_REMOVED_30D, r.BULK_DELETE_OPS,
    r.RELOAD_PATTERN_OPS, r.DML_PATTERN_TYPE
FROM ADMIN_DB.DUMMY.CKR_FINAL_RECOMMENDATIONS r
;


-- ############################################################################
-- VERIFICATION QUERIES (run after Python validation completes)
-- ############################################################################

-- Summary for latest run
SELECT
    COALESCE(FINAL_VERDICT, 'PENDING') AS status,
    COUNT(*) AS table_count,
    ROUND(SUM(est_annual_savings_usd), 0) AS annual_savings_usd,
    ROUND(SUM(est_annual_hours_saved), 0) AS hours_saved
FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS
WHERE BATCH_ID = (SELECT MAX(BATCH_ID) FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS)
GROUP BY 1
ORDER BY annual_savings_usd DESC;

-- Validated results for latest run
SELECT
    BATCH_ID,
    RANK,
    FULL_TABLE_NAME,
    FINAL_VERDICT,
    COALESCE(FINAL_CLUSTERING_KEY, RECOMMENDED_CLUSTER_BY) AS clustering_key,
    est_annual_savings_usd,
    est_annual_hours_saved,
    DETERMINISTIC_STATUS,
    COCO_STATUS,
    VERDICT_REASON
FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS
WHERE BATCH_ID = (SELECT MAX(BATCH_ID) FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS)
  AND FINAL_VERDICT IS NOT NULL
ORDER BY est_annual_savings_usd DESC;

-- History: compare across runs
SELECT
    RUN_DATE::DATE AS run_day,
    COUNT(*) AS total_tables,
    SUM(CASE WHEN FINAL_VERDICT LIKE 'APPROVED%' THEN 1 ELSE 0 END) AS approved,
    SUM(CASE WHEN FINAL_VERDICT LIKE 'MODIFY%' THEN 1 ELSE 0 END) AS modify,
    ROUND(SUM(est_annual_savings_usd), 0) AS total_savings
FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS
WHERE FINAL_VERDICT IS NOT NULL
GROUP BY 1
ORDER BY 1 DESC;
