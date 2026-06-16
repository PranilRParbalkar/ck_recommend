# Clustering Key Validation Rules & Best Practices

## Overview
This document outlines the validation rules and best practices for evaluating clustering key recommendations in Snowflake. These rules were applied during the analysis of clustering recommendations to ensure optimal implementation.

---

## Core Validation Framework

### 1. Query Pattern Analysis
**Rule**: Clustering keys must align with actual query filter patterns

**How to Validate**:
- Check `TOP_FILTER_COLUMNS` field for actual WHERE/JOIN usage
- Calculate filter alignment score: % of queries using clustering key columns
- Minimum recommended alignment: >20% query usage

**Red Flags**:
- Clustering key columns have <5% filter usage
- Top filter columns (>50% usage) are NOT in clustering key
- No dimensional filter patterns (only ID-based point lookups)

**Example**:
```
✅ GOOD: Clustering key uses columns with 72% and 18% filter usage
❌ BAD: Clustering key uses columns with 0% filter usage
❌ BAD: Top filter column (94% usage) is a unique ID
```

---

### 2. Cardinality Assessment
**Rule**: Clustering keys must have appropriate cardinality (not too high, not too low)

**Cardinality Guidelines**:
| Cardinality | Distinct Values | Suitability | Examples |
|-------------|-----------------|-------------|----------|
| **LOW** | 2-100 | ✅ Excellent | Status, Country, Type |
| **MEDIUM** | 100-10,000 | ✅ Good | Date, State/Province, Category |
| **HIGH** | 10,000-100,000 | ⚠️ Caution | Timestamp (hour-level), City |
| **VERY HIGH** | >100,000 | ❌ Reject | Unique IDs, Raw Timestamps |

**How to Validate**:
```sql
-- Check cardinality for candidate columns
SELECT 
  COUNT(DISTINCT column1) as col1_cardinality,
  COUNT(DISTINCT column2) as col2_cardinality,
  COUNT(*) as total_rows,
  COUNT(DISTINCT column1) * 100.0 / COUNT(*) as col1_uniqueness_pct
FROM your_table;
```

**Red Flags**:
- Column has >50% uniqueness (likely an ID or timestamp)
- Column has only 1 distinct value (no clustering benefit)
- First column has higher cardinality than second column

**Best Practice**: Order columns LOW → MEDIUM → HIGH cardinality

---

### 3. Timestamp Column Handling
**Rule**: ALWAYS convert timestamp columns to DATE or DATE_TRUNC for clustering

**Why**: Raw timestamps have extremely high cardinality
- `TIMESTAMP`: Millions of distinct values (seconds/milliseconds precision)
- `DATE`: Hundreds to thousands of distinct values
- Typical reduction: 50:1 or higher

**How to Validate**:
```sql
-- Compare timestamp vs date cardinality
SELECT 
  COUNT(DISTINCT timestamp_col) as timestamp_cardinality,
  COUNT(DISTINCT DATE_TRUNC('DAY', timestamp_col)) as date_cardinality,
  COUNT(DISTINCT DATE_TRUNC('MONTH', timestamp_col)) as month_cardinality
FROM your_table;
```

**Correct Patterns**:
```sql
-- ✅ GOOD: Convert to DATE
CLUSTER BY LINEAR(SITE, TO_DATE(START_TIMESTAMP))

-- ✅ GOOD: Use DATE_TRUNC
CLUSTER BY LINEAR(REGION, DATE_TRUNC('DAY', EVENT_TIME))

-- ✅ GOOD: Use DATE_TRUNC for month-level
CLUSTER BY LINEAR(CUSTOMER_TYPE, DATE_TRUNC('MONTH', ORDER_DATE))

-- ❌ BAD: Raw timestamp
CLUSTER BY LINEAR(SITE, START_TIMESTAMP)
```

---

### 4. ID Column Identification
**Rule**: Unique identifier columns must NEVER be used for clustering

**How to Identify ID Columns**:
- Column name contains: `_ID`, `_KEY`, `_PK`, `_HK`, `ENTITY_ID`
- Cardinality equals or is very close to row count (>95% unique)
- Marked as HIGH cardinality in recommendations

**Why IDs are Unsuitable**:
- Create millions of micro-partitions
- Extreme reclustering costs
- No query performance benefit (point lookups don't benefit from clustering)
- Automatic clustering maintenance overhead

**Examples**:
```
❌ REJECT: SUPPLIER_ENTITY_ID (372K distinct, 372K rows = 100% unique)
❌ REJECT: CUSTOMER_ACCOUNT_ID (3.27M distinct, 3.27M rows = 100% unique)
❌ REJECT: TRANSACTION_KEY (HIGH cardinality)
✅ APPROVE: CUSTOMER_COUNTRY (294 distinct values)
```

---

### 5. ROI Validation
**Rule**: Validate projected savings are realistic and material

**Metrics to Calculate**:
```sql
-- Savings per GB (efficiency metric)
savings_per_gb = NET_ANNUAL_SAVINGS_USD / SIZE_GB

-- Savings per query (query benefit)
savings_per_query = NET_ANNUAL_SAVINGS_USD / (QUERIES_30D * 12)

-- ROI ratio (maintenance cost consideration)
roi_ratio = NET_MONTHLY_CREDIT_SAVINGS / EST_MONTHLY_AC_COST

-- Time savings per read query
time_per_query = MONTHLY_HOURS_SAVED * 3600 / READ_QUERIES_30D
```

**ROI Grading**:
| Grade | Savings/GB | Annual Savings | Assessment |
|-------|------------|----------------|------------|
| **A+** | >$5,000 | >$2,000 | Excellent |
| **A** | $1,000-$5,000 | $1,000-$2,000 | Good |
| **B** | $500-$1,000 | $500-$1,000 | Acceptable |
| **C** | <$500 | <$500 | Marginal |

**Red Flags**:
- Savings projection seems inflated (e.g., $133K/GB for 0.04 GB table)
- Savings assume unsuitable key (ID column, raw timestamp)
- ROI ratio <10:1 (maintenance cost eats savings)
- Table is very small (<0.1 GB) and savings are minimal

---

### 6. MERGE Activity Risk Assessment
**Rule**: High MERGE activity increases clustering maintenance costs

**MERGE Pattern Types** (from recommendations):
| Pattern | Risk Level | AC Cost Inflation | Action |
|---------|------------|-------------------|--------|
| NO_MERGE | ✅ Low | 1.0x | Safe to implement |
| INSERT_DOMINANT_MERGE | ✅ Low | 1.0-1.1x | Safe to implement |
| MIXED_MERGE | ⚠️ Medium | 1.2x | Implement with monitoring |
| UPSERT_HEAVY | ⚠️ High | 1.3x | Caution - monitor costs |
| DELETE_HEAVY | ❌ Very High | 1.5x+ | Likely unsuitable |

**How to Assess**:
- Check `MERGE_IMPACT_WARNING` field
- Check `MERGE_PATTERN_TYPE` and `MERGE_PCT_OF_DML`
- Review `EST_MONTHLY_AC_COST` vs `NET_MONTHLY_CREDIT_SAVINGS`

**Mitigation**:
- Upsert-heavy tables: Use lower-cardinality keys, enable monitoring
- DELETE-heavy tables: Consider skipping clustering
- High AC cost: Reduce clustering key cardinality

---

### 7. Table Size Considerations
**Rule**: Very small tables may not benefit from clustering

**Size Guidelines**:
| Size | Row Count | Clustering Value | Recommendation |
|------|-----------|------------------|----------------|
| Tiny | <100K rows | ❌ Minimal | Skip unless high query volume |
| Small | 100K-1M rows | ⚠️ Case-by-case | Evaluate query patterns |
| Medium | 1M-100M rows | ✅ Likely beneficial | Good candidate |
| Large | >100M rows | ✅ High value | Prioritize |

**Exception**: Small tables with VERY high query volume may still benefit

**Example**:
```
Table: 0.01 GB, 3.4M rows, 72K queries/month
→ Small size BUT massive query volume → APPROVE
```

---

### 8. Special Table Types
**Rule**: Apply special considerations for specific table types

**Dynamic Tables**:
- Auto-refresh triggers reclustering
- Clustering often beneficial due to high read volume
- AC cost usually minimal
- ✅ Generally safe to cluster

**Staging/ETL Tables**:
- High turnover, frequent truncate/reload
- Clustering may be wasteful
- ⚠️ Review carefully

**Raw Replication Tables**:
- Often have upsert-heavy patterns
- May have large volumes
- ⚠️ High maintenance risk - proceed with caution

---

## Decision Framework

### Step 1: Query Pattern Check
```
IF top filter columns have <5% usage THEN
  IF top filter column is unique ID (>95% unique) THEN
    → REJECT: ID-based point lookups, clustering won't help
  ELSE
    → CAUTION: Low filter alignment, verify key choice
  END IF
END IF
```

### Step 2: Cardinality Check
```
FOR each column in clustering key:
  IF column cardinality / row count > 0.5 THEN
    → REJECT: Column too unique (likely ID or raw timestamp)
  ELSE IF column cardinality > 100,000 THEN
    → REJECT: Too high cardinality
  ELSE IF column is TIMESTAMP type THEN
    → MODIFY: Convert to DATE or DATE_TRUNC
  END IF
END FOR
```

### Step 3: Column Order Check
```
IF col1_cardinality > col2_cardinality THEN
  → MODIFY: Swap columns (lower cardinality first)
END IF
```

### Step 4: ROI Check
```
IF savings_per_gb > $1,000 AND annual_savings > $500 THEN
  → GOOD ROI
ELSE IF table_size < 0.1 GB AND annual_savings < $200 THEN
  → REJECT: Not worth the overhead
END IF
```

### Step 5: Risk Assessment
```
IF merge_pattern = 'UPSERT_HEAVY' OR 'DELETE_HEAVY' THEN
  IF roi_ratio < 10 THEN
    → REJECT: Maintenance cost too high
  ELSE
    → APPROVE WITH MONITORING
  END IF
END IF
```

---

## Validation Status Codes

Use these standardized status codes in `VERIFICATION_STATUS` and `VERIFICATION_NOTES`:

### Status Values
- **APPROVED**: Implement clustering key as suggested
- **MODIFY KEY THEN IMPLEMENT**: Change clustering key (better column order, DATE conversion, different columns)
- **APPROVED WITH MONITORING**: Implement but closely monitor costs (upsert-heavy, dynamic tables)
- **REJECTED - Not suitable for clustering**: Fundamental issues (ID-based queries, wrong pattern)
- **REJECTED - High-cardinality column**: Unsuitable column cardinality
- **REJECTED - Poor ROI**: Savings too low vs maintenance cost

---

## Common Anti-Patterns to Avoid

### ❌ Anti-Pattern 1: Clustering on Unique IDs
```sql
-- BAD: 100% unique column
CLUSTER BY LINEAR(CUSTOMER_ID)  -- 3.27M distinct / 3.27M rows
```

**Why**: Creates millions of micro-partitions, extreme cost, no benefit

**Fix**: Use business dimensions instead
```sql
-- GOOD: Low cardinality business dimensions
CLUSTER BY LINEAR(CUSTOMER_COUNTRY, CUSTOMER_STATUS)  -- 294 + 4 distinct
```

---

### ❌ Anti-Pattern 2: Raw Timestamp in Clustering Key
```sql
-- BAD: High cardinality timestamp
CLUSTER BY LINEAR(SITE, EVENT_TIMESTAMP)  -- 21.9M distinct timestamps
```

**Why**: Excessive cardinality causes expensive reclustering

**Fix**: Convert to DATE
```sql
-- GOOD: Date-level granularity
CLUSTER BY LINEAR(SITE, TO_DATE(EVENT_TIMESTAMP))  -- 686 distinct dates
```

---

### ❌ Anti-Pattern 3: Wrong Column Order
```sql
-- BAD: High cardinality first
CLUSTER BY LINEAR(STATE, COUNTRY)  -- 3,157 distinct, 175 distinct
```

**Why**: Less efficient partition pruning

**Fix**: Lower cardinality first
```sql
-- GOOD: Low cardinality first
CLUSTER BY LINEAR(COUNTRY, STATE)  -- 175 distinct, 3,157 distinct
```

---

### ❌ Anti-Pattern 4: Clustering Non-Filtered Columns
```sql
-- BAD: Columns never used in WHERE/JOIN
CLUSTER BY LINEAR(COUNTRY, STATUS)  -- 0% query usage on both
```

**Why**: No query benefit if columns aren't filtered

**Fix**: Use columns that appear in actual queries
```sql
-- GOOD: Columns frequently filtered
CLUSTER BY LINEAR(ENTITY_ID, LOAD_DATE)  -- 94% and 45% query usage
-- Wait, ENTITY_ID is unique! → REJECT entire recommendation
```

---

## Checklist for Validation

Use this checklist when validating each clustering recommendation:

- [ ] **Query Patterns**: Does clustering key align with TOP_FILTER_COLUMNS?
- [ ] **Cardinality**: Are all columns LOW or MEDIUM cardinality?
- [ ] **ID Detection**: Are any columns unique identifiers (>95% unique)?
- [ ] **Timestamp Handling**: Are timestamp columns converted to DATE?
- [ ] **Column Order**: Is lowest cardinality column first?
- [ ] **ROI Validation**: Is savings-per-GB and annual savings material?
- [ ] **MERGE Risk**: Is MERGE pattern manageable (<1.3x inflation)?
- [ ] **Table Size**: Is table large enough to benefit?
- [ ] **Special Type**: Any special considerations (dynamic table, staging, etc.)?
- [ ] **DDL Correctness**: Is DDL command syntactically correct?

---

## Output Format for VERIFICATION_NOTES

Use this standardized markdown format:

```markdown
**Status**: [APPROVED | MODIFY KEY THEN IMPLEMENT | REJECTED] | **Savings**: $X,XXX/year

**Query Pattern Analysis**: 
[Analysis of filter usage vs clustering key alignment]

**Key Analysis**: 
[Cardinality assessment, column suitability]

**Alternative/Modified Key**: 
[If applicable: better key recommendation with reasoning]

**ROI Validation**: 
[Savings metrics, ROI grade]

**Risk Assessment**: 
[MERGE patterns, maintenance costs, warnings]

**DDL Command**:
[Correct DDL with any modifications]

**Recommendation**: 
[Clear action statement]
```

---

## Example Validations

### Example 1: Approved Implementation
```markdown
**Status**: APPROVED | **Savings**: $4,370/year | **Priority**: TIER_1

**Query Pattern Analysis**: 
Clustering key uses COUNTRY (4.28% filter usage) and VERIFICATION_STATUS. 
Top filters are ACCOUNT_ENTITY_ID (72.96%) and GOLDEN_ACCOUNT_MDM_ID (18.66%), 
but both are 100% unique IDs (3.27M distinct = unsuitable).

**Key Analysis**: 
LINEAR(ENTERPRISE_ACCOUNT_COUNTRY, ENTERPRISE_ACCOUNT_VERIFICATION_STATUS)
- Cardinality: LOW (294), LOW (4) - Optimal
- No better alternatives (ID columns unsuitable)

**ROI**: EXCELLENT - $11,207/GB, zero AC maintenance cost

**Risk**: LOW-MEDIUM - Moderate MERGE activity (1.2x)

**Recommendation**: IMPLEMENT AS-IS
```

---

### Example 2: Modified Key (Date Conversion)
```markdown
**Status**: MODIFY KEY THEN IMPLEMENT | **Savings**: $2,397/year

**Timestamp Issue**: 
Raw TIMESTAMP cardinality: 21.9M (52% unique)
DATE cardinality: 686 (good)

**Current Key**: LINEAR(START_TIMESTAMP, SITE)
**Better Key**: LINEAR(SITE, TO_DATE(START_TIMESTAMP))

**Reasoning**: 
- SITE has 88x more filter usage (37,911 vs 7 queries)
- SITE cardinality (43) better for first position
- DATE conversion reduces cardinality 50:1

**DDL**:
ALTER TABLE GLD_MFG_PRD_DB.FACTORY.MACHINE_EVENT
CLUSTER BY LINEAR(SITE, TO_DATE(START_TIMESTAMP));

**Recommendation**: MODIFY to use DATE conversion and swap column order
```

---

### Example 3: Rejected (ID-Based Queries)
```markdown
**Status**: REJECTED - Not suitable for clustering | **Projected Savings**: $5,339 (likely incorrect)

**Query Pattern Issue**: 
SUPPLIER_ENTITY_ID: 94.58% WHERE filters, 9.36% JOINs
→ 100% unique column (372K distinct = 372K rows)
→ Queries are ID-based point lookups

**No dimensional filters**: 
Investigated COUNTRY (175 distinct), STATUS (2 distinct), ACCOUNT_GROUP (22 distinct)
→ All have 0% query usage

**Why Clustering Cannot Help**: 
Point lookups by unique ID do not benefit from clustering.
High-cardinality ID creates millions of micro-partitions with extreme costs.

**Recommendation**: REJECT clustering entirely. 
Consider search optimization for lookup performance if needed.
```

---

## Automation Guidelines

When automating validation:

1. **Query existing recommendations**:
   ```sql
   SELECT * FROM recommendations_table
   WHERE VERIFICATION_STATUS = 'PENDING'
   ORDER BY NET_ANNUAL_SAVINGS_USD DESC
   LIMIT 50;
   ```

2. **For each recommendation**:
   - Fetch table schema
   - Calculate column cardinalities
   - Parse TOP_FILTER_COLUMNS
   - Apply decision framework
   - Generate verification notes

3. **Update results**:
   ```sql
   UPDATE recommendations_table
   SET VERIFICATION_STATUS = 'DONE',
       VERIFICATION_NOTES = '[Generated analysis]'
   WHERE FULL_TABLE_NAME = 'X';
   ```

4. **Prioritize**:
   - TIER_1 first (immediate action)
   - TIER_2 next (recommended)
   - TIER_3+ as capacity allows

---

## References

- Snowflake Documentation: [Clustering Keys](https://docs.snowflake.com/en/user-guide/tables-clustering-keys)
- Best Practices: [Automatic Clustering](https://docs.snowflake.com/en/user-guide/tables-auto-reclustering)
- Cost Management: [Understanding Clustering Costs](https://docs.snowflake.com/en/user-guide/cost-understanding-compute#automatic-clustering)

---

**Document Version**: 1.0  
**Last Updated**: 2026-05-21  
**Maintained By**: Data Engineering Team
