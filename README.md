# Clustering Key Recommendation & Validation Project

## Purpose

This project provides an end-to-end pipeline for:
1. **Finding** clustering key candidates across your Snowflake account
2. **Scoring** them by potential credit/cost savings
3. **Validating** each recommendation using CoCo (Cortex Code) or rule-based analysis

## Project Structure

```
CK/
|-- AGENTS.md                              # CoCo agent instructions
|-- README.md                              # This file
|-- sql/
|   |-- ClusteringKeyRec.sql               # Recommendation engine (Steps 0-8)
|   |-- ValidateRecommendations.sql        # Validation init & auto-reject rules
|
|-- validation/
|   |-- validate_with_coco.py              # Python script: CoCo SDK + direct validation
|   |-- CoCo_Validation_Workflow.md        # Manual CoCo validation steps (reference)
|
|-- docs/
|   |-- clustering_key_validation_rules.md # Complete validation rulebook
```

## Quick Start

### Step 1: Run the Recommendation Engine

Execute `sql/ClusteringKeyRec.sql` in Snowflake (or have CoCo run it step by step):

| Table | Purpose |
|-------|---------|
| `CKR_CONFIG` | Configurable parameters |
| `CKR_STEP1_TABLE_SCANS` | Table scan/pruning metrics |
| `CKR_STEP2_CREDIT_ATTRIBUTION` | Proportional credit allocation |
| `CKR_STEP3_COLUMN_FILTERS` | Top filter columns per table |
| `CKR_STEP4_DML_PATTERNS` | DML churn detection |
| `CKR_STEP5_TABLE_METADATA` | Table sizes, existing keys |
| `CKR_STEP6_ELIMINATIONS` | Elimination rules applied |
| `CKR_STEP7_FINAL_RECOMMENDATIONS` | Scored, ranked recommendations |
| `CKR_FINAL_RECOMMENDATIONS` | Top 50 enriched candidates |
| `CKR_ELIMINATED_TABLES` | Tables that failed filters |
| `CKR_EXECUTIVE_SUMMARY` | High-level summary |

### Step 2: Initialize Validation

Execute `sql/ValidateRecommendations.sql` to:
- Create `CKR_VALIDATION_RESULTS` with verification columns
- Auto-reject obvious ID columns (name pattern matching)
- Mark remaining as `PENDING - Awaiting CoCo Validation`

Note: Timestamp detection is now done per-table in the Python script (fast) instead of via slow account-wide COLUMNS view.

### Step 3: Run Validation Script

```bash
# CoCo SDK mode (intelligent analysis via Cortex Code)
python validation/validate_with_coco.py --batch-size 10

# Direct mode (rule-based, no SDK needed)
python validation/validate_with_coco.py --direct --batch-size 50

# Validate a specific table
python validation/validate_with_coco.py --table "GLD_MFG_PRD_DB.FACTORY.MACHINE_EVENT"
```

The script:
1. Fetches pending recommendations from `CKR_VALIDATION_RESULTS`
2. Queries per-table column types via `INFORMATION_SCHEMA` (instant)
3. Queries actual cardinalities from the target table
4. Applies validation rules (CoCo SDK or direct)
5. Updates `VERIFICATION_STATUS`, `VERIFICATION_NOTES`, `MODIFIED_CLUSTERING_KEY`

### Step 4: Review & Implement

```sql
-- Summary
SELECT VERIFICATION_STATUS, COUNT(*), ROUND(SUM(est_annual_savings_usd), 0)
FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS GROUP BY 1;

-- Implementation-ready DDL
SELECT FULL_TABLE_NAME,
       COALESCE(MODIFIED_ALTER_STATEMENT, alter_statement) AS ddl,
       est_annual_savings_usd
FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS
WHERE VERIFICATION_STATUS IN ('APPROVED', 'MODIFY KEY THEN IMPLEMENT', 'APPROVED WITH MONITORING')
ORDER BY est_annual_savings_usd DESC;
```

## Validation Modes

| Mode | Command | Use Case |
|------|---------|----------|
| **CoCo SDK** | `python validate_with_coco.py` | Full AI-powered analysis with edge case reasoning |
| **Direct** | `python validate_with_coco.py --direct` | Fast rule-based checks (no SDK dependency) |
| **Interactive CoCo** | Ask CoCo in chat | Manual one-at-a-time validation with conversation |

## Configuration

Edit parameters in Step 0 of `ClusteringKeyRec.sql`:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `LOOKBACK_DAYS` | 30 | Analysis window |
| `CREDIT_RATE_USD` | 2.76 | $/credit |
| `MIN_PARTITIONS_SCANNED` | 1,000 | Minimum scan volume |
| `MIN_QUERIES` | 10 | Minimum query count |
| `MAX_PRUNE_PCT` | 80 | Skip already-well-pruned tables |
| `MIN_TABLE_BYTES` | 100MB | Skip tiny tables |
| `SAFETY_FACTOR` | 0.70 | Conservative savings multiplier |
| `TOP_N` | 50 | Number of recommendations |

## Validation Rules Summary

| Check | Pass Criteria | Fail Action |
|-------|--------------|-------------|
| Cardinality | <50% unique, <100K distinct | REJECT |
| Timestamp | Must use TO_DATE() | MODIFY |
| Column Order | Lower cardinality first | MODIFY |
| Query Alignment | >5% filter usage | FLAG |
| ROI | >$500/year, >$500/GB | REJECT if poor |
| DML Risk | UPSERT_HEAVY / DELETE_HEAVY | MONITOR |

## Prerequisites

- **Role**: SYSADMIN or equivalent
- **Python packages**: `snowflake-connector-python`, `cortex-code-agent-sdk` (optional)
- **Permissions**:
  - SELECT on `ADMIN_DB.ACCOUNT_USAGE.*` views
  - SELECT on `SNOWFLAKE.ACCOUNT_USAGE.TABLES`
  - CREATE TABLE on `ADMIN_DB.DUMMY`
  - SELECT on target tables (for cardinality checks)
  - SELECT on `{DB}.INFORMATION_SCHEMA.COLUMNS` (per-table schema lookup)

## Safe to Re-Run

All tables are `CREATE OR REPLACE TRANSIENT` - safe to re-run at any time without cleanup.
The Python script commits each update individually and can resume from where it left off.
