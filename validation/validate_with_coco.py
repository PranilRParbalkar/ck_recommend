#!/usr/bin/env python3
"""
Clustering Key Validation with Cortex Code (CoCo) SDK
======================================================

Validates clustering key recommendations using a HYBRID approach:
1. Deterministic rules produce guaranteed status (cardinality, timestamps, etc.)
2. Domain knowledge overrides for known SAP/manufacturing patterns
3. CoCo SDK provides intelligent analysis, alternative investigation, verification
4. Cross-environment consistency ensures same key across PRD/QA/DEV

The final VERIFICATION_NOTES contains end-to-end analysis with all stats.

Usage:
    python validate_with_coco.py                    # Validate top 10 pending (CoCo + rules)
    python validate_with_coco.py --batch-size 5     # Validate top 5
    python validate_with_coco.py --direct           # Rule-based only (no CoCo SDK)
    python validate_with_coco.py --table "DB.SCH.T" # Validate specific table
"""

import asyncio
import argparse
import os
import re
import logging
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple

import snowflake.connector

# Try importing CoCo SDK - fall back to direct mode if not available
try:
    from cortex_code_agent_sdk import query, CortexCodeAgentOptions
    COCO_SDK_AVAILABLE = True
except ImportError:
    COCO_SDK_AVAILABLE = False
    print("WARNING: cortex-code-agent-sdk not installed. Running in --direct mode only.")

# ============================================================================
# Configuration
# ============================================================================
CONNECTION_NAME = "KIA94549.privatelink"
DATABASE = "ADMIN_DB"
SCHEMA = "DUMMY"
VALIDATION_TABLE = "CKR_VALIDATION_RESULTS"

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('validation_run.log', mode='a')
    ]
)
log = logging.getLogger(__name__)


# ============================================================================
# DOMAIN KNOWLEDGE: Known SAP, Oracle EBS & Manufacturing Table Patterns
# ============================================================================
# Key format: table_name_pattern -> (col1, col2) or (col1, expression)
# These are hardcoded based on organizational best practices at Eaton.
# CoCo will VERIFY these against actual cardinality before applying.
DOMAIN_KEYS = {
    # --- SAP FI/CO (Financial Accounting / Controlling) ---
    'JEST': ('BUKRS', 'GJAHR'),       # Status table - company code + fiscal year
    'BKPF': ('BUKRS', 'GJAHR'),       # Document header - company code + fiscal year
    'BSEG': ('BUKRS', 'GJAHR'),       # Document line items
    'ACDOCA': ('RLDNR', 'GJAHR'),     # Universal Journal - ledger + fiscal year
    'FAGLFLEXA': ('RLDNR', 'RYEAR'),  # GL line items - ledger + year
    'BSID': ('BUKRS', 'GJAHR'),       # Customer open items
    'BSAD': ('BUKRS', 'GJAHR'),       # Customer cleared items
    'BSIK': ('BUKRS', 'GJAHR'),       # Vendor open items
    'BSAK': ('BUKRS', 'GJAHR'),       # Vendor cleared items
    
    # --- SAP SD (Sales & Distribution) ---
    'VBAP': ('VKORG', 'TO_DATE(ERDAT)'),  # Sales order items - sales org + creation date
    'VBAK': ('VKORG', 'TO_DATE(ERDAT)'),  # Sales order header
    'LIKP': ('VKORG', 'TO_DATE(ERDAT)'),  # Delivery header
    'LIPS': ('VKORG', 'TO_DATE(ERDAT)'),  # Delivery items
    'VBRP': ('VKORG', 'FKDAT'),           # Billing items - sales org + billing date
    
    # --- SAP MM (Materials Management) ---
    'EKKO': ('BUKRS', 'TO_DATE(AEDAT)'),  # Purchasing header
    'EKPO': ('BUKRS', 'TO_DATE(AEDAT)'),  # Purchasing items
    'MSEG': ('BUKRS', 'MJAHR'),           # Material movements
    'MKPF': ('BUKRS', 'MJAHR'),           # Material document header
    'MARA': ('MTART', 'MATKL'),           # Material master - type + group
    'MARC': ('WERKS', 'MTART'),           # Plant-material - plant + type
    
    # --- SAP PP (Production Planning) ---
    'AFKO': ('WERKS', 'GJAHR'),    # Production order header
    'AFPO': ('WERKS', 'GJAHR'),    # Production order items
    
    # --- Oracle EBS (Eaton PULSEODS_ORA12) ---
    'MTL_MATERIAL_TRANSACTIONS': ('ORGANIZATION_ID', 'TO_DATE(TRANSACTION_DATE)'),
    'MTL_SYSTEM_ITEMS_B': ('ORGANIZATION_ID', 'ITEM_TYPE'),
    'AP_INVOICES_ALL': ('ORG_ID', 'TO_DATE(INVOICE_DATE)'),
    'AP_INVOICE_LINES_ALL': ('ORG_ID', 'TO_DATE(ACCOUNTING_DATE)'),
    'AR_PAYMENT_SCHEDULES_ALL': ('ORG_ID', 'TO_DATE(DUE_DATE)'),
    'GL_JE_LINES': ('SET_OF_BOOKS_ID', 'PERIOD_NAME'),
    'GL_JE_HEADERS': ('SET_OF_BOOKS_ID', 'PERIOD_NAME'),
    'OE_ORDER_LINES_ALL': ('ORG_ID', 'TO_DATE(ORDERED_DATE)'),
    'PO_HEADERS_ALL': ('ORG_ID', 'TO_DATE(CREATION_DATE)'),
    'PO_LINES_ALL': ('ORG_ID', 'TO_DATE(CREATION_DATE)'),
    'WIP_ENTITIES': ('ORGANIZATION_ID', 'TO_DATE(CREATION_DATE)'),
    'CST_ITEM_COSTS': ('ORGANIZATION_ID', 'COST_TYPE_ID'),
    
    # --- SLT Patterns (SAP Live Transfer replication) ---
    # SLT tables always have SLT_DELETE as a status flag (2 values: X or space)
    # These are BRZ layer tables - cluster by flag + business partition key
    
    # --- Manufacturing / IoT Event tables ---
    'MACHINE_EVENT': ('SITE', 'TO_DATE(START_TIMESTAMP)'),
    'EQUIPMENT_EVENT': ('SITE', 'TO_DATE(EVENT_TIMESTAMP)'),
    'SENSOR_READING': ('DEVICE_ID', 'TO_DATE(READING_TIMESTAMP)'),
}

# Pattern-based rules (applied when exact match fails)
DOMAIN_PATTERNS = {
    # SLT tables: SLT_DELETE is always a good first key (binary flag)
    'SLT_': {'prefer_cols': ['SLT_DELETE', 'BUKRS', 'WERKS', 'VKORG']},
    # DIM_ tables: look for type/category columns
    'DIM_': {'prefer_cols': ['TYPE', 'CATEGORY', 'STATUS', 'ACTIVE_FLG']},
    # FACT_ tables: date + org key
    'FACT_': {'prefer_cols': ['TO_DATE(DATE_KEY)', 'ORG_ID', 'PLANT_ID']},
    # STG tables (staging): same as source pattern
    '_STG': {'prefer_cols': ['SCHEMA_NAME', 'SOURCE_SYSTEM']},
}


def get_domain_recommendation(table_name: str) -> Optional[Tuple[str, str]]:
    """Check if table matches a known domain pattern. Returns (col1, col2) or None."""
    # Exact match first
    if table_name in DOMAIN_KEYS:
        return DOMAIN_KEYS[table_name]
    # Partial match (e.g., table_name contains pattern)
    for pattern, key in DOMAIN_KEYS.items():
        if pattern in table_name:
            return key
    return None


def get_domain_pattern_hints(table_name: str) -> Optional[Dict]:
    """Get pattern-based hints for column selection (not exact keys, just preferred columns)."""
    for pattern, hints in DOMAIN_PATTERNS.items():
        if pattern in table_name:
            return hints
    return None


# ============================================================================
# Snowflake Connection
# ============================================================================
def connect_snowflake(connection_name: str = None) -> snowflake.connector.SnowflakeConnection:
    """Connect to Snowflake using configured connection."""
    conn_name = connection_name or os.getenv("SNOWFLAKE_CONNECTION_NAME", CONNECTION_NAME)
    conn = snowflake.connector.connect(connection_name=conn_name)
    cursor = conn.cursor()
    cursor.execute("USE ROLE SYSADMIN")
    cursor.execute(f"USE DATABASE {DATABASE}")
    cursor.execute(f"USE SCHEMA {SCHEMA}")
    cursor.close()
    log.info(f"Connected to Snowflake ({conn_name})")
    return conn


# ============================================================================
# Data Access Layer
# ============================================================================
def get_pending_recommendations(conn, batch_size: int = 10, specific_table: str = None) -> List[Dict]:
    """Fetch pending recommendations from CKR_VALIDATION_RESULTS."""
    if specific_table:
        where_clause = f"WHERE FULL_TABLE_NAME = '{specific_table}' AND BATCH_ID = (SELECT MAX(BATCH_ID) FROM {DATABASE}.{SCHEMA}.{VALIDATION_TABLE})"
    else:
        where_clause = f"WHERE (FINAL_VERDICT IS NULL OR FINAL_VERDICT LIKE 'PENDING%') AND BATCH_ID = (SELECT MAX(BATCH_ID) FROM {DATABASE}.{SCHEMA}.{VALIDATION_TABLE})"

    sql = f"""
    SELECT
        RANK, FULL_TABLE_NAME, DATABASE_NAME, SCHEMA_NAME, TABLE_NAME,
        KEY_COL_1, KEY_COL_2, KEY_COL_3,
        recommended_cluster_by, alter_statement,
        key1_query_count, key2_query_count,
        key1_current_prune_pct, key2_current_prune_pct,
        TOP_FILTER_COLUMNS,
        est_annual_savings_usd, est_annual_hours_saved,
        est_cost_savings_usd_30d, est_credit_savings,
        size_gb, row_count, total_queries, prune_pct,
        dml_pattern_type, dml_operations_30d, bulk_delete_ops,
        rows_added_30d, rows_removed_30d
    FROM {DATABASE}.{SCHEMA}.{VALIDATION_TABLE}
    {where_clause}
    ORDER BY est_annual_savings_usd DESC
    LIMIT {batch_size}
    """

    cursor = conn.cursor()
    cursor.execute(sql)
    columns = [desc[0] for desc in cursor.description]
    rows = cursor.fetchall()
    cursor.close()

    results = [dict(zip(columns, row)) for row in rows]
    log.info(f"Fetched {len(results)} pending recommendations")
    return results


def get_column_types(conn, database: str, schema: str, table: str, columns: List[str]) -> Dict[str, str]:
    """Get data types for specific columns using fast INFORMATION_SCHEMA lookup."""
    if not columns:
        return {}

    col_list = ", ".join(f"'{c}'" for c in columns if c)
    sql = f"""
    SELECT COLUMN_NAME, DATA_TYPE
    FROM {database}.INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = '{schema}'
      AND TABLE_NAME = '{table}'
      AND COLUMN_NAME IN ({col_list})
    """

    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        result = {row[0]: row[1] for row in cursor.fetchall()}
        cursor.close()
        return result
    except Exception as e:
        log.warning(f"Could not fetch column types for {database}.{schema}.{table}: {e}")
        return {}


def get_null_percentages(conn, full_table_name: str, columns: List[str]) -> Dict[str, float]:
    """Check NULL percentage for key columns. High NULL = skewed distribution."""
    if not columns:
        return {}

    select_parts = []
    for i, col in enumerate(columns):
        if col:
            select_parts.append(f'ROUND(SUM(CASE WHEN "{col}" IS NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) AS COL{i}_NULL_PCT')

    sql = f"SELECT {', '.join(select_parts)} FROM {full_table_name}"

    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        row = cursor.fetchone()
        columns_desc = [desc[0] for desc in cursor.description]
        result_row = dict(zip(columns_desc, row))
        cursor.close()

        null_pcts = {}
        for i, col in enumerate(columns):
            if col:
                null_pcts[col] = float(result_row.get(f"COL{i}_NULL_PCT", 0) or 0)
        return null_pcts
    except Exception as e:
        log.warning(f"Could not check NULL pcts for {full_table_name}: {e}")
        return {}


def get_actual_cardinalities(conn, full_table_name: str, columns: List[str]) -> Dict[str, Dict]:
    """Query actual cardinality for clustering key columns using APPROX_COUNT_DISTINCT.
    
    Uses HyperLogLog estimation (~2% error) which is 10-50x faster than exact COUNT(DISTINCT).
    This is perfectly acceptable for clustering key validation where we only need to classify:
    - <100 distinct: EXCELLENT
    - <10,000: GOOD
    - >100,000: CAUTION
    - >95% unique: REJECT
    """
    if not columns:
        return {}

    select_parts = []
    for i, col in enumerate(columns):
        if col:
            # Quote column names to handle spaces and special characters
            select_parts.append(f'APPROX_COUNT_DISTINCT("{col}") AS COL{i}_CARDINALITY')
    select_parts.append("COUNT(*) AS TOTAL_ROWS")

    sql = f"SELECT {', '.join(select_parts)} FROM {full_table_name}"

    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        row = cursor.fetchone()
        columns_desc = [desc[0] for desc in cursor.description]
        result_row = dict(zip(columns_desc, row))
        cursor.close()

        total_rows = int(result_row.get('TOTAL_ROWS', 0))
        cardinalities = {}
        for i, col in enumerate(columns):
            if col:
                card = int(result_row.get(f"COL{i}_CARDINALITY", 0))
                uniqueness = (card * 100.0 / total_rows) if total_rows > 0 else 0
                cardinalities[col] = {
                    'cardinality': card,
                    'total_rows': total_rows,
                    'uniqueness_pct': round(uniqueness, 2)
                }

        return cardinalities
    except Exception as e:
        log.warning(f"Could not fetch cardinalities for {full_table_name}: {e}")
        return {}


def update_validation_result(conn, full_table_name: str, 
                             deterministic_status: str, deterministic_notes: str,
                             coco_status: str = None, coco_notes: str = None,
                             final_verdict: str = None, final_key: str = None,
                             final_ddl: str = None, verdict_reason: str = None,
                             merge_modification: str = None):
    """Update CKR_VALIDATION_RESULTS with structured validation outcome."""
    
    # Final verdict logic: CoCo overrides deterministic if present, otherwise deterministic wins
    if not final_verdict:
        final_verdict = coco_status or deterministic_status
    
    sql = f"""
    UPDATE {DATABASE}.{SCHEMA}.{VALIDATION_TABLE}
    SET DETERMINISTIC_STATUS = %s,
        DETERMINISTIC_NOTES = %s,
        COCO_STATUS = %s,
        COCO_NOTES = %s,
        FINAL_VERDICT = %s,
        FINAL_CLUSTERING_KEY = %s,
        FINAL_ALTER_STATEMENT = %s,
        VERDICT_REASON = %s,
        MERGE_MODIFICATION = %s,
        VALIDATED_AT = CURRENT_TIMESTAMP()
    WHERE FULL_TABLE_NAME = %s
      AND BATCH_ID = (SELECT MAX(BATCH_ID) FROM {DATABASE}.{SCHEMA}.{VALIDATION_TABLE})
    """

    cursor = conn.cursor()
    cursor.execute(sql, (
        deterministic_status,
        deterministic_notes or '',
        coco_status,
        coco_notes or '',
        final_verdict,
        final_key,
        final_ddl,
        verdict_reason or '',
        merge_modification,
        full_table_name
    ))
    conn.commit()
    cursor.close()
    log.info(f"Updated: {full_table_name} -> {final_verdict}")


# ============================================================================
# Deterministic Validation (Rule-Based)
# ============================================================================
def build_deterministic_notes(rec: Dict, det: Dict) -> str:
    """Build concise deterministic validation notes."""
    key_col_1 = rec['KEY_COL_1']
    key_col_2 = rec.get('KEY_COL_2')
    
    parts = []
    # Cardinality summary
    card1 = det.get('card1', {})
    card2 = det.get('card2', {})
    if card1:
        suit = "REJECT" if card1['uniqueness_pct'] > 95 else "CAUTION" if card1['cardinality'] > 10000 else "GOOD"
        parts.append(f"{key_col_1}: {card1['cardinality']:,} distinct ({card1['uniqueness_pct']}% unique) [{det.get('col1_type','')}] -> {suit}")
    if card2:
        suit = "REJECT" if card2['uniqueness_pct'] > 95 else "CAUTION" if card2['cardinality'] > 10000 else "GOOD"
        parts.append(f"{key_col_2}: {card2['cardinality']:,} distinct ({card2['uniqueness_pct']}% unique) [{det.get('col2_type','')}] -> {suit}")
    
    # Issues
    if det.get('issues'):
        parts.append("Issues: " + "; ".join(det['issues']))
    
    # ROI
    parts.append(f"ROI: ${det.get('savings_per_gb', 0):,.0f}/GB (Grade {det.get('roi_grade', '?')})")
    parts.append(f"DML: {det.get('dml_pattern', 'N/A')}")
    
    return " | ".join(parts)


def validate_deterministic(rec: Dict, col_types: Dict, cardinalities: Dict) -> Dict:
    """
    Apply rule-based validation. Returns a dict with all findings.
    This ALWAYS produces a valid status (never Parse Error).
    """
    full_table = rec['FULL_TABLE_NAME']
    table_name = rec['TABLE_NAME']
    key_col_1 = rec['KEY_COL_1']
    key_col_2 = rec['KEY_COL_2']
    annual_savings = float(rec['EST_ANNUAL_SAVINGS_USD'] or 0)
    size_gb = float(rec['SIZE_GB'] or 0.01)
    dml_pattern = rec['DML_PATTERN_TYPE'] or 'NO_DML'

    issues = []
    status = "APPROVED"
    modified_key = None
    modified_ddl = None
    domain_override = None

    # --- Check 0: Domain knowledge override ---
    domain_rec = get_domain_recommendation(table_name)
    if domain_rec:
        domain_col1, domain_col2 = domain_rec
        domain_override = f"Domain rule: {table_name} -> ({domain_col1}, {domain_col2})"
        # If current key doesn't match domain recommendation
        if key_col_1 != domain_col1 or (key_col_2 and key_col_2 != domain_col2):
            status = "MODIFY KEY THEN IMPLEMENT"
            modified_key = f"LINEAR({domain_col1}, {domain_col2})"
            modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY LINEAR({domain_col1}, {domain_col2});"
            issues.append(f"DOMAIN OVERRIDE: Standard key for {table_name} is ({domain_col1}, {domain_col2}). "
                          f"Current recommendation ({key_col_1}, {key_col_2}) overridden by domain knowledge.")

    # --- Check 1: Cardinality / ID detection ---
    card1 = cardinalities.get(key_col_1, {})
    card2 = cardinalities.get(key_col_2, {}) if key_col_2 else {}

    if card1.get('uniqueness_pct', 0) > 95:
        issues.append(f"CRITICAL: {key_col_1} has {card1['uniqueness_pct']}% uniqueness "
                      f"({card1['cardinality']:,} distinct / {card1['total_rows']:,} rows). "
                      f"This is a unique identifier - unsuitable for clustering.")
        
        # If col_2 is good, drop col_1 and use col_2 alone -> MODIFY (not reject)
        if card2 and card2.get('uniqueness_pct', 0) < 50:
            status = "MODIFY KEY THEN IMPLEMENT"
            modified_key = f"LINEAR({key_col_2})"
            modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY LINEAR({key_col_2});"
            issues.append(f"RECOVERY: Dropping {key_col_1} (PK), using {key_col_2} ({card2['cardinality']:,} distinct) as sole key.")
        # Or if domain key exists, use it
        elif domain_rec and not modified_key:
            domain_col1, domain_col2 = domain_rec
            status = "MODIFY KEY THEN IMPLEMENT"
            modified_key = f"LINEAR({domain_col1}, {domain_col2})"
            modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY LINEAR({domain_col1}, {domain_col2});"
        else:
            # No good alternative found — reject
            status = "REJECTED - High-cardinality column"
    elif card1.get('cardinality', 0) > 100000 and not domain_override:
        issues.append(f"WARNING: {key_col_1} has high cardinality ({card1['cardinality']:,} distinct).")

    if card2 and card2.get('uniqueness_pct', 0) > 95 and not domain_override:
        issues.append(f"CRITICAL: {key_col_2} has {card2['uniqueness_pct']}% uniqueness. Unsuitable.")
        if status == "APPROVED":
            status = "MODIFY KEY THEN IMPLEMENT"
            # Drop col_2, keep col_1 only
            modified_key = f"LINEAR({key_col_1})"
            modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY LINEAR({key_col_1});"

    # --- Check 2: NULL skew detection ---
    # A column with >80% NULLs creates one giant partition group — ineffective for clustering
    if card1.get('null_pct', 0) > 80:
        issues.append(f"SKEW: {key_col_1} has {card1['null_pct']}% NULL values. "
                      f"Clustering will create one massive partition for NULLs.")
        if status == "APPROVED":
            status = "MODIFY KEY THEN IMPLEMENT"
        # If col2 is available and not skewed, swap
        if key_col_2 and card2.get('null_pct', 0) < 50:
            modified_key = f"LINEAR({key_col_2})"
            modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY LINEAR({key_col_2});"
    
    if key_col_2 and card2.get('null_pct', 0) > 80:
        issues.append(f"SKEW: {key_col_2} has {card2['null_pct']}% NULL values. Dropping from key.")
        if status == "APPROVED":
            status = "MODIFY KEY THEN IMPLEMENT"
        if not modified_key:
            modified_key = f"LINEAR({key_col_1})"
            modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY LINEAR({key_col_1});"

    # --- Check 3: Timestamp detection ---
    col1_type = col_types.get(key_col_1, '')
    col2_type = col_types.get(key_col_2, '') if key_col_2 else ''

    if 'TIMESTAMP' in col1_type.upper() and not domain_override:
        if status not in ("REJECTED - High-cardinality column",):
            status = "MODIFY KEY THEN IMPLEMENT"
        issues.append(f"TIMESTAMP: {key_col_1} is {col1_type}. Must convert to DATE.")
        if not modified_key:
            if key_col_2:
                modified_key = f"LINEAR(TO_DATE({key_col_1}), {key_col_2})"
            else:
                modified_key = f"LINEAR(TO_DATE({key_col_1}))"
            modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY {modified_key};"

    if key_col_2 and 'TIMESTAMP' in col2_type.upper() and not domain_override:
        issues.append(f"TIMESTAMP: {key_col_2} is {col2_type}. Must convert to DATE.")

    # --- Check 3: Duplicate column (same col as col1 and col2) ---
    if key_col_2 and key_col_1 == key_col_2 and not domain_override:
        issues.append(f"DUPLICATE: {key_col_1} appears as both col1 and col2. Using single column key.")
        if status == "APPROVED":
            status = "MODIFY KEY THEN IMPLEMENT"
        if not modified_key:
            modified_key = f"LINEAR({key_col_1})"
            modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY LINEAR({key_col_1});"

    # --- Check 4: Column order (lower cardinality first) ---
    if key_col_2 and card1 and card2 and not domain_override:
        if card1.get('cardinality', 0) > card2.get('cardinality', 0) * 2:
            if status == "APPROVED":
                status = "MODIFY KEY THEN IMPLEMENT"
            issues.append(f"COLUMN ORDER: {key_col_1} ({card1['cardinality']:,}) has higher cardinality "
                          f"than {key_col_2} ({card2['cardinality']:,}). Consider swapping.")
            if not modified_key:
                modified_key = f"LINEAR({key_col_2}, {key_col_1})"
                modified_ddl = f"ALTER TABLE {full_table} CLUSTER BY LINEAR({key_col_2}, {key_col_1});"

    # --- Check 5: DML risk ---
    if dml_pattern in ('UPSERT_HEAVY', 'DELETE_HEAVY'):
        if status == "APPROVED":
            status = "APPROVED WITH MONITORING"
        issues.append(f"DML RISK: Pattern is {dml_pattern} ({rec.get('DML_OPERATIONS_30D', 0)} ops/30d). "
                      f"Monitor reclustering costs after implementation.")

    # --- Check 6: ROI ---
    savings_per_gb = annual_savings / max(size_gb, 0.01)
    roi_grade = "A+" if savings_per_gb > 5000 else "A" if savings_per_gb > 1000 else "B" if savings_per_gb > 500 else "C"

    return {
        'status': status,
        'modified_key': modified_key,
        'modified_ddl': modified_ddl,
        'issues': issues,
        'domain_override': domain_override,
        'savings_per_gb': savings_per_gb,
        'roi_grade': roi_grade,
        'card1': card1,
        'card2': card2,
        'col1_type': col1_type,
        'col2_type': col2_type,
        'annual_savings': annual_savings,
        'size_gb': size_gb,
        'dml_pattern': dml_pattern,
    }


# ============================================================================
# Comprehensive Notes Builder
# ============================================================================
def build_comprehensive_notes(rec: Dict, deterministic: Dict, coco_analysis: str = None) -> str:
    """
    Build end-to-end verification notes combining deterministic validation + CoCo analysis.
    This is the final content written to VERIFICATION_NOTES.
    """
    full_table = rec['FULL_TABLE_NAME']
    key_col_1 = rec['KEY_COL_1']
    key_col_2 = rec['KEY_COL_2']
    status = deterministic['status']
    modified_key = deterministic['modified_key']
    modified_ddl = deterministic['modified_ddl']

    # --- HEADER: Final Decision ---
    final_key = modified_key or rec.get('RECOMMENDED_CLUSTER_BY', '')
    notes = f"**DECISION**: {status} | **Key**: {final_key}\n"
    notes += f"**Savings**: ${deterministic['annual_savings']:,.0f}/year | "
    notes += f"**ROI**: ${deterministic['savings_per_gb']:,.0f}/GB (Grade {deterministic['roi_grade']}) | "
    notes += f"**Hours**: {float(rec.get('EST_ANNUAL_HOURS_SAVED') or 0):.0f}/year\n\n"

    # --- SECTION 1: Deterministic Validation ---
    notes += "--- DETERMINISTIC VALIDATION ---\n"

    # Cardinality
    card1 = deterministic['card1']
    card2 = deterministic['card2']
    if card1:
        suit1 = "REJECT" if card1['uniqueness_pct'] > 95 else "CAUTION" if card1['cardinality'] > 10000 else "GOOD"
        notes += f"- {key_col_1}: {card1['cardinality']:,} distinct ({card1['uniqueness_pct']}% unique) [{deterministic['col1_type']}] - {suit1}\n"
    if card2:
        suit2 = "REJECT" if card2['uniqueness_pct'] > 95 else "CAUTION" if card2['cardinality'] > 10000 else "GOOD"
        notes += f"- {key_col_2}: {card2['cardinality']:,} distinct ({card2['uniqueness_pct']}% unique) [{deterministic['col2_type']}] - {suit2}\n"

    # Query alignment
    notes += f"- Query alignment: col1={rec.get('KEY1_QUERY_COUNT', 0)} queries, col2={rec.get('KEY2_QUERY_COUNT', 0)} queries\n"
    notes += f"- Top filters: {rec.get('TOP_FILTER_COLUMNS', 'N/A')}\n"

    # DML & metrics
    notes += f"- DML pattern: {deterministic['dml_pattern']} ({rec.get('DML_OPERATIONS_30D', 0)} ops/30d)\n"
    notes += f"- Current pruning: {float(rec.get('PRUNE_PCT') or 0):.1f}% (headroom: {100 - float(rec.get('PRUNE_PCT') or 0):.0f}%)\n"
    notes += f"- Table: {deterministic['size_gb']:.2f} GB, {rec.get('ROW_COUNT', 0):,} rows, {rec.get('TOTAL_QUERIES', 0)} queries/30d\n"

    # Domain rule
    if deterministic['domain_override']:
        notes += f"- {deterministic['domain_override']}\n"

    # Issues
    if deterministic['issues']:
        notes += "\nIssues found:\n"
        for issue in deterministic['issues']:
            notes += f"  - {issue}\n"

    notes += "\n"

    # --- SECTION 2: CoCo Analysis (if available) ---
    if coco_analysis:
        notes += "--- COCO VERIFICATION ---\n"
        # Truncate CoCo analysis to fit within 4000 char limit
        max_coco_len = 4000 - len(notes) - 200  # Reserve space for DDL section
        if len(coco_analysis) > max_coco_len:
            coco_analysis = coco_analysis[:max_coco_len] + "...[truncated]"
        notes += coco_analysis + "\n\n"
    else:
        notes += "--- COCO VERIFICATION ---\nDirect mode (rule-based only, no CoCo SDK analysis)\n\n"

    # --- SECTION 3: Implementation ---
    notes += "--- IMPLEMENTATION ---\n"
    if modified_ddl:
        notes += f"{modified_ddl}\n"
        notes += f"-- Original: {rec.get('ALTER_STATEMENT', '')}\n"
    else:
        notes += f"{rec.get('ALTER_STATEMENT', '')}\n"

    return notes


# ============================================================================
# CoCo SDK System Prompt - Deep Snowflake & Eaton Domain Knowledge
# ============================================================================
COCO_SYSTEM_PROMPT = """You are a Snowflake clustering key expert with deep domain knowledge of Eaton Corporation's data platform.

## SNOWFLAKE CLUSTERING KEY PRINCIPLES

1. **Always use LINEAR() syntax** - better for range and equality predicates, Snowflake's recommended approach
2. **Max 3 columns** in a clustering key - more adds overhead without benefit
3. **Lowest cardinality column FIRST** - drives broad partition elimination
4. **Ideal cardinality range**: 10 - 10,000 distinct values per column
5. **TIMESTAMP columns must be wrapped in TO_DATE()** - raw timestamps have millions of distinct values (one per second), TO_DATE() reduces to ~365/year
6. **Micro-partition sweet spot**: A column that divides a table into 100-10,000 groups creates optimal partition alignment
7. **Reclustering cost**: Snowflake automatically reclusters in background. INSERT_ONLY tables = cheap. MERGE/DELETE heavy = expensive reclustering.
8. **Never cluster by**: Primary keys (_PK, _ID, _HK), hash keys, ROWIDs, or any column with >95% uniqueness
9. **Never include columns with >50% NULL** in a clustering key — NULLs create one massive partition group that cannot be pruned. If the MEASURED CARDINALITIES section shows a column with NULL >50%, you MUST exclude it from your FINAL_KEY even if it has high query count.

## EATON DATA ARCHITECTURE

### Database Layers
- **BRZ_ databases** (Bronze): Raw source replicas via SLT/CDC replication. Cluster by source partition keys (BUKRS, WERKS, VKORG, ORGANIZATION_ID)
- **SLV_ databases** (Silver): Cleaned and conformed. Cluster by business keys used in downstream JOINs
- **GLD_ databases** (Gold): Star schema / DWH. Cluster by most-filtered dimension keys
- **ADMIN_DB**: Platform utilities, metadata

### Source Systems
- **PULSEODS_SLT_***: SAP tables via SLT (SAP Landscape Transformation). Always have SLT_DELETE column (2 values: 'X' or space)
- **PULSEODS_ORA12_***: Oracle EBS 12.x tables. Have SCHEMA_NAME column (4-8 distinct values = Oracle source instances)
- **UNITY_***: Cross-system integration tables

### Column Naming Conventions (ANTI-PATTERNS - never cluster by these)
- `PK_*`: Primary key (always unique)
- `*_ID` at the end of column name: Usually unique identifier (check cardinality!)
- `*_KEY` at the end: Surrogate key (usually unique)
- `*_HK`: Hash key (always unique)
- `SK_*`: Surrogate key (always unique)

### Column Naming Conventions (GOOD candidates)
- `SLT_DELETE`: Binary flag (2 values) - excellent first key for SLT tables
- `INACT`: Active/inactive flag (2 values) - excellent
- `ACTIVE_FLG`: Binary flag
- `BUKRS`: SAP company code (50-200 values at Eaton) - excellent
- `WERKS`: SAP plant code (100-400 values) - excellent
- `VKORG`: SAP sales organization (20-50 values) - excellent
- `GJAHR`: Fiscal year (5-10 values) - excellent
- `SCHEMA_NAME`: Oracle source instance (4-8 values) - excellent
- `ORGANIZATION_ID`: Oracle org (50-300 values) - good
- `*_TYPE`, `*_CATEGORY`, `*_STATUS`: Usually low cardinality - check!
- `*_DATE`, `*_DATUM`: Date columns - good if medium cardinality

## YOUR ROLE IN THE VALIDATION PIPELINE

IMPORTANT: When querying account usage views, ALWAYS use ADMIN_DB.ACCOUNT_USAGE (NOT SNOWFLAKE.ACCOUNT_USAGE). Examples:
- ADMIN_DB.ACCOUNT_USAGE.QUERY_HISTORY (not SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY)
- ADMIN_DB.ACCOUNT_USAGE.COLUMN_QUERY_PRUNING_HISTORY (not SNOWFLAKE.ACCOUNT_USAGE.*)

You receive:
1. The deterministic engine's recommendation (which columns, estimated savings)
2. Actual measured cardinalities from the table
3. Preliminary status from rule-based validation

Your job:
- VERIFY if the savings make sense for the table size and query volume
- CONFIRM or OVERRIDE the deterministic decision with reasoning
- If the key is rejected/modified, **investigate the table schema** and **suggest a concrete alternative**
- Run SQL to check cardinality of candidate columns when suggesting alternatives
- Always provide a FINAL_STATUS, FINAL_KEY, and FINAL_DDL at the end
"""
def build_coco_prompt(rec: Dict, col_types: Dict, cardinalities: Dict, deterministic: Dict) -> str:
    """Build prompt for CoCo including deterministic findings for verification."""

    full_table = rec['FULL_TABLE_NAME']
    table_name = rec['TABLE_NAME']
    key_col_1 = rec['KEY_COL_1']
    table_id = rec.get('TABLE_ID', 0)
    key_col_2 = rec['KEY_COL_2'] or 'None'

    # Format cardinality info + NULL warnings
    card_info = ""
    null_warnings = ""
    for col, data in cardinalities.items():
        card_info += f"  - {col}: {data['cardinality']:,} distinct, {data['uniqueness_pct']}% unique, NULL={data.get('null_pct', 0)}%, type={col_types.get(col, 'UNKNOWN')}\n"
        if data.get('null_pct', 0) > 50:
            null_warnings += f"  - WARNING: {col} has {data.get('null_pct', 0)}% NULL values — DO NOT include in clustering key (creates one massive partition for NULLs)\n"

    # Format issues from deterministic pass
    det_issues = "\n".join(f"  - {i}" for i in deterministic['issues']) if deterministic['issues'] else "  None"

    # Domain knowledge context (exact match)
    domain_ctx = ""
    domain_rec = get_domain_recommendation(rec['TABLE_NAME'])
    if domain_rec:
        domain_ctx = f"""
## DOMAIN KNOWLEDGE (organizational standard)
This is a known table pattern. Standard clustering key: LINEAR({domain_rec[0]}, {domain_rec[1]})
Reason: Based on Eaton's established best practices for this table type.
CoCo should VERIFY this domain key exists in the table and has appropriate cardinality.
"""

    # Pattern-based hints (when exact match fails)
    pattern_hints = ""
    pattern_info = get_domain_pattern_hints(rec['TABLE_NAME'])
    if pattern_info and not domain_rec:
        preferred = ", ".join(pattern_info.get('prefer_cols', []))
        pattern_hints = f"""
## PATTERN HINT
Table name matches a known naming pattern. Preferred columns to consider: {preferred}
These are columns that typically work well for this table category at Eaton.
"""

    # Layer context
    db_name = rec['DATABASE_NAME']
    layer_ctx = ""
    if 'BRZ' in db_name:
        layer_ctx = "Layer: BRONZE (raw source replica). Cluster by source partition keys."
    elif 'SLV' in db_name:
        layer_ctx = "Layer: SILVER (cleaned/conformed). Cluster by business keys used in JOINs."
    elif 'GLD' in db_name:
        layer_ctx = "Layer: GOLD (star schema). Cluster by most-filtered dimension keys."

    prompt = f"""A deterministic engine produced a recommendation and preliminary validation. Your job is to VERIFY the findings, check if they make sense, and suggest the BEST clustering key for this table.

## TABLE: {full_table}
- Recommended Key: {rec['RECOMMENDED_CLUSTER_BY']}
- Size: {float(rec['SIZE_GB'] or 0):.2f} GB | Rows: {rec['ROW_COUNT']:,} | Queries/30d: {rec['TOTAL_QUERIES']}
- Annual Savings: ${float(rec['EST_ANNUAL_SAVINGS_USD'] or 0):,.0f} | Hours: {float(rec.get('EST_ANNUAL_HOURS_SAVED') or 0):.0f}/year
- Current Pruning: {float(rec['PRUNE_PCT'] or 0):.1f}% (headroom: {100 - float(rec['PRUNE_PCT'] or 0):.0f}%) | DML: {rec['DML_PATTERN_TYPE']}
- {layer_ctx}

## MEASURED CARDINALITIES (via APPROX_COUNT_DISTINCT)
{card_info}{null_warnings}
## QUERY PATTERNS (from 30-day COLUMN_QUERY_PRUNING_HISTORY)
- Top Filters: {rec.get('TOP_FILTER_COLUMNS', 'N/A')}
- Col1 queries: {rec.get('KEY1_QUERY_COUNT', 0)} | Col2 queries: {rec.get('KEY2_QUERY_COUNT', 0)}

## DETERMINISTIC FINDINGS (rule-based, preliminary)
- Status: {deterministic['status']}
- Issues: 
{det_issues}
- Modified key (if any): {deterministic['modified_key'] or 'None'}
{domain_ctx}{pattern_hints}
## YOUR TASKS
1. **Verify savings**: Do the deterministic findings make sense? Are the savings realistic given {100 - float(rec['PRUNE_PCT'] or 0):.0f}% of partitions being scanned unnecessarily?

2. **Evaluate key quality**: Based on the cardinalities, NULL percentages, and query patterns provided, is the recommended key optimal? Consider skew, column order, and filter alignment.

3. **Check workload type AND MERGE pattern** (CRITICAL):
   Step A - Get workload mix:
   ```sql
   SELECT QUERY_TYPE, COUNT(*) AS cnt, SUM(TOTAL_ELAPSED_TIME)/1000 AS elapsed_sec
   FROM ADMIN_DB.ACCOUNT_USAGE.QUERY_HISTORY
   WHERE QUERY_TEXT ILIKE '%{table_name}%'
     AND START_TIME >= DATEADD('day', -30, CURRENT_TIMESTAMP())
     AND QUERY_TYPE IN ('SELECT','MERGE','INSERT','UPDATE','DELETE')
   GROUP BY 1 ORDER BY 3 DESC;
   ```
   Step B - If MERGE queries exist, examine the ON clause pattern:
   ```sql
   SELECT QUERY_TEXT
   FROM ADMIN_DB.ACCOUNT_USAGE.QUERY_HISTORY
   WHERE QUERY_TEXT ILIKE '%MERGE%{table_name}%'
     AND QUERY_TYPE = 'MERGE'
     AND START_TIME >= DATEADD('day', -30, CURRENT_TIMESTAMP())
   ORDER BY TOTAL_ELAPSED_TIME DESC
   LIMIT 3;
   ```
   Step C - MERGE hash() detection rules:
   - If MERGE ON clause contains `hash(col1, col2, ...)` or `MD5(...)` or `SHA1(...)`: 
     FLAG: "hash() in MERGE ON clause PREVENTS partition pruning regardless of clustering key"
   - Identify the actual PK columns inside the hash() call
   - RECOMMEND: "Remove hash() wrapper. Use direct equality: ON src.col1 = tgt.col1 AND src.col2 = tgt.col2"
   - If hash is removed AND clustering key aligns with those PK columns, MERGE will benefit from pruning
   - Include in verdict: "MERGE queries (X% of elapsed time) currently bypass pruning due to hash(). Recommend query modification: [specific rewrite]. After modification + clustering, MERGE pruning benefit estimated at Y%."
   
   Interpretation:
   - If MERGE/INSERT/UPDATE dominate (>60% elapsed) AND hash() is present: status = "APPROVED WITH MONITORING" and include query modification recommendation
   - If MERGE dominates but NO hash(): clustering on WHERE-filter columns still benefits SELECT queries
   - If SELECT dominates (>60% elapsed): clustering directly benefits the workload

4. **Verify filter alignment**: Confirm proposed columns are actually used in WHERE clauses by expensive SELECT queries:
   ```sql
   SELECT COLUMN_NAME, SUM(AGGREGATE_QUERY_ELAPSED_TIME)/1000 AS elapsed_sec, SUM(NUM_QUERIES) AS queries
   FROM ADMIN_DB.ACCOUNT_USAGE.COLUMN_QUERY_PRUNING_HISTORY
   WHERE TABLE_ID = {table_id} AND ACCESS_TYPE = 'WHERE'
     AND INTERVAL_START_TIME >= DATEADD('day', -30, CURRENT_TIMESTAMP())
   GROUP BY 1 ORDER BY 2 DESC LIMIT 5;
   ```
   If the proposed key columns do NOT appear here, REJECT and suggest columns that DO.

5. **Estimate reclustering cost** (for DML tables): If DML pattern is INSERT_ONLY with high volume or UPSERT_HEAVY, note that:
   - INSERT_ONLY: Low reclustering cost (~$0.50-2/day for large tables)
   - UPSERT_HEAVY/MERGE: Higher reclustering cost (~$2-10/day) as clustering is disrupted by updates
   - State whether expected reclustering cost is justified by the savings

6. **Investigate alternatives** (if key is rejected or misaligned): Check cardinality of the actual WHERE columns:
   - SELECT APPROX_COUNT_DISTINCT("col_name") FROM {full_table}

7. **Final recommendation**: Provide the BEST clustering key. State clearly:
   - Which queries WILL benefit (SELECT with WHERE filters on key columns)
   - Which queries will NOT benefit (MERGE on PK, point lookups)
   - Expected net benefit after reclustering cost
   - If MERGE uses hash(): Include the MERGE query modification recommendation (remove hash, use direct equality)
   - If query modification is needed, state: "QUERY MODIFICATION REQUIRED: [specific rewrite suggestion]"

Keep your response concise (under 1000 words). At the END, include these EXACT lines:
FINAL_STATUS: <APPROVED | MODIFY KEY THEN IMPLEMENT | APPROVED WITH MONITORING | REJECTED - High-cardinality column | REJECTED - Not suitable for clustering>
FINAL_KEY: <LINEAR(...) expression or None>
FINAL_DDL: <ALTER TABLE {full_table} CLUSTER BY LINEAR(...); or None>
MERGE_MODIFICATION: <If hash() detected in MERGE ON clause, provide the rewrite here. Example: "Remove hash(COL1,COL2) from ON clause. Use: ON src.COL1 = tgt.COL1 AND src.COL2 = tgt.COL2" | None>
"""
    return prompt


async def call_coco_sdk(prompt: str, connection_name: str) -> str:
    """Send prompt to CoCo SDK with domain-enriched system prompt."""
    from cortex_code_agent_sdk.types import AssistantMessage, ResultMessage, TextBlock

    def _log_stderr(line: str):
        log.warning(f"    [SDK stderr] {line.strip()}")

    options = CortexCodeAgentOptions(
        connection=connection_name,
        max_turns=15,
        permission_mode="bypassPermissions",
        allow_dangerously_skip_permissions=True,
        stderr=_log_stderr,
        system_prompt=COCO_SYSTEM_PROMPT,
    )

    response_stream = query(prompt=prompt, options=options)

    chunks = []
    try:
        async with asyncio.timeout(600):
            async for message in response_stream:
                msg_type = type(message).__name__
                # Debug: log every message type received
                log.debug(f"    [SDK] Message type: {msg_type}")
                
                if isinstance(message, AssistantMessage):
                    for block in message.content:
                        block_type = type(block).__name__
                        if isinstance(block, TextBlock):
                            chunks.append(block.text)
                            log.debug(f"    [SDK] TextBlock: {block.text[:80]}...")
                        else:
                            log.debug(f"    [SDK] Non-text block: {block_type}")
                elif isinstance(message, ResultMessage):
                    log.info(f"    [SDK] ResultMessage: subtype={message.subtype}, has_result={message.result is not None}, is_error={message.is_error}, stop_reason={message.stop_reason}")
                    if message.result:
                        chunks.append(message.result)
                    elif message.is_error:
                        # Capture error details
                        error_info = f"subtype={message.subtype}, stop_reason={message.stop_reason}, usage={message.usage}"
                        log.error(f"    [SDK] CoCo execution error: {error_info}")
                        return f"[CoCo error: {error_info}]"
                else:
                    # Catch-all: log unknown message types with their attributes
                    attrs = [a for a in dir(message) if not a.startswith('_')]
                    log.debug(f"    [SDK] Other ({msg_type}): attrs={attrs[:5]}")
    except (TimeoutError, asyncio.TimeoutError):
        log.warning("CoCo validation timed out (600s)")
        return "[CoCo timed out after 600s. Using deterministic result.]"
    except Exception as e:
        log.error(f"CoCo SDK error: {e}")
        return f"[CoCo SDK error: {str(e)}. Using deterministic result.]"

    log.info(f"    [SDK] Total chunks collected: {len(chunks)}, total chars: {sum(len(c) for c in chunks)}")
    return ''.join(chunks)


def parse_coco_overrides(coco_response: str) -> Dict:
    """
    Extract FINAL_STATUS/FINAL_KEY/FINAL_DDL/MERGE_MODIFICATION from CoCo response using regex.
    Falls back gracefully if CoCo didn't follow the format.
    """
    result = {'status': None, 'key': None, 'ddl': None, 'merge_modification': None}

    # Strip markdown bold formatting that CoCo sometimes adds
    clean_response = coco_response.replace('**', '')

    # Try FINAL_STATUS first (our preferred format)
    status_match = re.search(r'FINAL_STATUS:\s*(.+?)(?:\n|$)', clean_response)
    if status_match:
        result['status'] = status_match.group(1).strip()

    # Fallback: try STATUS: format
    if not result['status']:
        status_match = re.search(r'^STATUS:\s*(.+?)(?:\n|$)', clean_response, re.MULTILINE)
        if status_match:
            result['status'] = status_match.group(1).strip()

    # Extract key
    key_match = re.search(r'FINAL_KEY:\s*(.+?)(?:\n|$)', clean_response)
    if key_match:
        val = key_match.group(1).strip()
        if val.lower() != 'none':
            result['key'] = val
    else:
        key_match = re.search(r'MODIFIED_KEY:\s*(.+?)(?:\n|$)', clean_response)
        if key_match:
            val = key_match.group(1).strip()
            if val.lower() != 'none':
                result['key'] = val

    # Extract DDL
    ddl_match = re.search(r'FINAL_DDL:\s*(.+?)(?:\n|$)', clean_response)
    if ddl_match:
        val = ddl_match.group(1).strip()
        if val.lower() != 'none':
            result['ddl'] = val
    else:
        # Try to find ALTER TABLE ... CLUSTER BY in the response
        ddl_match = re.search(r'(ALTER TABLE\s+\S+\s+CLUSTER BY\s+LINEAR\([^)]+\);?)', clean_response, re.IGNORECASE)
        if ddl_match:
            result['ddl'] = ddl_match.group(1).strip()

    # Extract MERGE_MODIFICATION
    merge_match = re.search(r'MERGE_MODIFICATION:\s*(.+?)(?:\n|$)', clean_response)
    if merge_match:
        val = merge_match.group(1).strip()
        if val.lower() != 'none':
            result['merge_modification'] = val
    else:
        # Fallback: detect hash() recommendation in free text
        hash_match = re.search(r'[Rr]emove\s+hash\([^)]*\)[^.]*\.', clean_response)
        if hash_match:
            result['merge_modification'] = hash_match.group(0).strip()

    return result


# ============================================================================
# Cross-Environment Consistency
# ============================================================================
def apply_cross_env_consistency(conn):
    """
    Ensure same table in different environments (PRD/QA/DEV) gets same clustering key.
    Uses PRD as the canonical source. Copies validation to QA/DEV instances.
    """
    log.info("\n--- Cross-Environment Consistency Pass ---")

    # Find tables that exist in multiple envs and have been validated in PRD
    sql = f"""
    SELECT TABLE_NAME, SCHEMA_NAME,
           COUNT(DISTINCT DATABASE_NAME) AS env_count,
           MAX(CASE WHEN DATABASE_NAME LIKE '%PRD%' THEN FINAL_VERDICT END) AS prd_status,
           MAX(CASE WHEN DATABASE_NAME LIKE '%PRD%' THEN VERDICT_REASON END) AS prd_reason,
           MAX(CASE WHEN DATABASE_NAME LIKE '%PRD%' THEN FINAL_CLUSTERING_KEY END) AS prd_key,
           MAX(CASE WHEN DATABASE_NAME LIKE '%PRD%' THEN FINAL_ALTER_STATEMENT END) AS prd_ddl
    FROM {DATABASE}.{SCHEMA}.{VALIDATION_TABLE}
    GROUP BY TABLE_NAME, SCHEMA_NAME
    HAVING COUNT(DISTINCT DATABASE_NAME) > 1
       AND MAX(CASE WHEN DATABASE_NAME LIKE '%PRD%' THEN FINAL_VERDICT END) IS NOT NULL
       AND MAX(CASE WHEN DATABASE_NAME LIKE '%PRD%' THEN FINAL_VERDICT END) NOT LIKE 'PENDING%'
    """

    cursor = conn.cursor()
    cursor.execute(sql)
    groups = cursor.fetchall()
    columns = [desc[0] for desc in cursor.description]
    cursor.close()

    updated = 0
    for row in groups:
        group = dict(zip(columns, row))
        table_name = group['TABLE_NAME']
        schema_name = group['SCHEMA_NAME']
        prd_status = group['PRD_STATUS']
        prd_key = group['PRD_KEY']
        prd_ddl = group['PRD_DDL']

        # Update non-PRD instances to match PRD
        update_sql = f"""
        UPDATE {DATABASE}.{SCHEMA}.{VALIDATION_TABLE}
        SET FINAL_VERDICT = %s,
            FINAL_CLUSTERING_KEY = %s,
            FINAL_ALTER_STATEMENT = %s,
            VERDICT_REASON = %s,
            VALIDATED_AT = CURRENT_TIMESTAMP()
        WHERE TABLE_NAME = %s AND SCHEMA_NAME = %s
          AND DATABASE_NAME NOT LIKE '%%PRD%%'
          AND (FINAL_VERDICT IS NULL OR FINAL_VERDICT LIKE 'PENDING%%')
        """

        cursor = conn.cursor()
        cursor.execute(update_sql, (prd_status, prd_key, prd_ddl, f"Cross-env: aligned with PRD ({prd_status})", table_name, schema_name))
        rows_affected = cursor.rowcount
        cursor.close()

        if rows_affected > 0:
            updated += rows_affected
            log.info(f"  Aligned {table_name} across {group['ENV_COUNT']} envs -> {prd_status}")

    conn.commit()
    log.info(f"  Cross-env consistency: {updated} rows updated")


# ============================================================================
# Single Table Validation (used by both sequential and parallel modes)
# ============================================================================
async def validate_single_table(rec: Dict, conn, conn_name: str, direct_mode: bool, idx: int, total: int) -> Tuple[bool, str]:
    """Validate a single table. Returns (success, status)."""
    full_table = rec['FULL_TABLE_NAME']
    log.info(f"\n[{idx}/{total}] Validating: {full_table}")
    log.info(f"  Key: {rec['RECOMMENDED_CLUSTER_BY']} | Savings: ${float(rec['EST_ANNUAL_SAVINGS_USD'] or 0):,.0f}/year")

    try:
        # Step 2: Get column types (fast INFORMATION_SCHEMA lookup)
        key_columns = [c for c in [rec['KEY_COL_1'], rec['KEY_COL_2'], rec['KEY_COL_3']] if c]
        col_types = get_column_types(conn, rec['DATABASE_NAME'], rec['SCHEMA_NAME'], rec['TABLE_NAME'], key_columns)
        log.info(f"  Column types: {col_types}")

        # Step 3: Get actual cardinalities + NULL skew
        cardinalities = get_actual_cardinalities(conn, full_table, key_columns)
        null_pcts = get_null_percentages(conn, full_table, key_columns)
        for col, data in cardinalities.items():
            null_info = f", NULL={null_pcts.get(col, 0)}%" if null_pcts.get(col, 0) > 5 else ""
            log.info(f"  {col}: {data['cardinality']:,} distinct ({data['uniqueness_pct']}% unique){null_info}")
            # Attach NULL pct to cardinality data for use in deterministic rules
            data['null_pct'] = null_pcts.get(col, 0)

        # Step 4: Deterministic validation (always runs - guaranteed status)
        deterministic = validate_deterministic(rec, col_types, cardinalities)
        det_status = deterministic['status']
        det_notes = build_deterministic_notes(rec, deterministic)
        log.info(f"  Deterministic: {det_status}")

        # Step 5: CoCo SDK analysis (if not direct mode)
        coco_status = None
        coco_notes = None
        coco_key = None
        coco_ddl = None
        if not direct_mode:
            prompt = build_coco_prompt(rec, col_types, cardinalities, deterministic)
            coco_response = await call_coco_sdk(prompt, conn_name)
            coco_notes = coco_response

            # Extract CoCo's verdict
            coco_overrides = parse_coco_overrides(coco_response)
            coco_status = coco_overrides.get('status')
            coco_key = coco_overrides.get('key')
            coco_ddl = coco_overrides.get('ddl')
            merge_mod = coco_overrides.get('merge_modification')
            if coco_status:
                log.info(f"  CoCo verdict: {coco_status}")
            if merge_mod:
                log.info(f"  MERGE modification: {merge_mod}")
            
            # SAFEGUARD: Strip any NULL-heavy columns (>50%) from CoCo's suggested key
            if coco_key and cardinalities:
                null_cols = [col for col, data in cardinalities.items() if data.get('null_pct', 0) > 50]
                if null_cols:
                    for nc in null_cols:
                        if nc in coco_key:
                            coco_key = coco_key.replace(f', {nc}', '').replace(f'{nc}, ', '').replace(nc, '')
                            log.info(f"  Stripped NULL-heavy column '{nc}' from CoCo key")
                    coco_key = re.sub(r'LINEAR\(\s*,\s*', 'LINEAR(', coco_key)
                    coco_key = re.sub(r',\s*\)', ')', coco_key)
                    coco_key = re.sub(r',\s*,', ',', coco_key)
                    if coco_key == 'LINEAR()':
                        coco_key = None
                    if coco_key:
                        coco_ddl = f"ALTER TABLE {full_table} CLUSTER BY {coco_key};"

        # Step 6: Determine final verdict
        # CoCo overrides deterministic if it provides a status, otherwise deterministic wins
        final_verdict = coco_status or det_status
        # Always populate final key/DDL — use modified if available, otherwise original recommendation
        final_key = coco_key or deterministic.get('modified_key') or f"LINEAR({rec['KEY_COL_1']}" + (f", {rec['KEY_COL_2']})" if rec.get('KEY_COL_2') else ")")
        final_ddl = coco_ddl or deterministic.get('modified_ddl') or f"ALTER TABLE {full_table} CLUSTER BY {final_key};"
        
        # Build a short reason for the final decision
        if coco_status and coco_status != det_status:
            verdict_reason = f"CoCo overrode deterministic ({det_status} -> {coco_status})"
        elif coco_status:
            verdict_reason = f"CoCo confirmed: {det_status}"
        else:
            verdict_reason = f"Deterministic only (no CoCo): {det_status}"
        
        # Append MERGE modification recommendation if detected
        if merge_mod:
            verdict_reason += f" | MERGE QUERY MODIFICATION: {merge_mod}"
            # Also append to coco_notes for visibility in the report
            if coco_notes:
                coco_notes += f"\n\n--- MERGE ANALYSIS ---\n{merge_mod}"
            else:
                coco_notes = f"MERGE ANALYSIS: {merge_mod}"

        # Step 7: Update table with structured results
        update_validation_result(
            conn, full_table,
            deterministic_status=det_status,
            deterministic_notes=det_notes,
            coco_status=coco_status,
            coco_notes=coco_notes,
            final_verdict=final_verdict,
            final_key=final_key,
            final_ddl=final_ddl,
            verdict_reason=verdict_reason,
            merge_modification=merge_mod
        )
        log.info(f"  Final verdict: {final_verdict}")
        return (True, final_verdict)

    except Exception as e:
        log.error(f"  FAILED: {e}")
        update_validation_result(
            conn, full_table,
            deterministic_status="ERROR",
            deterministic_notes=f"Validation error: {str(e)}",
            final_verdict="PENDING - Validation Error",
            verdict_reason=str(e)
        )
        return (False, "ERROR")


# ============================================================================
# Parallel CoCo Validation
# ============================================================================
async def validate_parallel_batch(recs: List[Dict], conn, conn_name: str, direct_mode: bool) -> Tuple[int, int]:
    """
    Validate a batch of tables with parallel CoCo SDK calls.
    
    Strategy:
    - Cardinality queries submitted in PARALLEL (async Snowflake queries)
    - CoCo SDK calls run in parallel (independent API calls)
    - Results are written back sequentially
    """
    total = len(recs)
    
    # Phase 1: Submit ALL cardinality queries in parallel, then collect
    log.info(f"\n--- Phase 1: Gathering data for {total} tables (PARALLEL) ---")
    prepared = []
    
    # Step 1a: Submit all cardinality queries asynchronously
    async_queries = []  # [(rec, cursor, query_id, key_columns)]
    for i, rec in enumerate(recs, 1):
        full_table = rec['FULL_TABLE_NAME']
        key_columns = [c for c in [rec['KEY_COL_1'], rec['KEY_COL_2'], rec.get('KEY_COL_3')] if c]
        
        if not key_columns:
            async_queries.append((rec, None, None, key_columns))
            continue
        
        # Build APPROX_COUNT_DISTINCT query with quoted column names
        select_parts = [f'APPROX_COUNT_DISTINCT("{col}") AS COL{i}_CARDINALITY' for i, col in enumerate(key_columns)]
        select_parts.append("COUNT(*) AS TOTAL_ROWS")
        sql = f"SELECT {', '.join(select_parts)} FROM {full_table}"
        
        try:
            cursor = conn.cursor()
            cursor.execute_async(sql)
            query_id = cursor.sfqid
            async_queries.append((rec, cursor, query_id, key_columns))
            log.info(f"  [{i}/{total}] Submitted: {full_table}")
        except Exception as e:
            log.warning(f"  [{i}/{total}] Failed to submit {full_table}: {e}")
            async_queries.append((rec, None, None, key_columns))
    
    # Step 1b: Collect all results (wait for each to complete)
    log.info(f"  Waiting for {len([q for q in async_queries if q[1]])} parallel queries...")
    for i, (rec, cursor, query_id, key_columns) in enumerate(async_queries, 1):
        full_table = rec['FULL_TABLE_NAME']
        
        try:
            # Get column types (fast INFORMATION_SCHEMA - always instant)
            col_types = get_column_types(conn, rec['DATABASE_NAME'], rec['SCHEMA_NAME'], rec['TABLE_NAME'], key_columns)
            
            # Collect cardinality result
            cardinalities = {}
            if cursor and query_id:
                # Wait for async query to complete
                query_status = conn.get_query_status_throw_if_error(query_id)
                while conn.is_still_running(query_status):
                    time.sleep(0.5)
                    query_status = conn.get_query_status_throw_if_error(query_id)
                
                cursor.get_results_from_sfqid(query_id)
                row = cursor.fetchone()
                columns_desc = [desc[0] for desc in cursor.description]
                result_row = dict(zip(columns_desc, row))
                cursor.close()
                
                total_rows = int(result_row.get('TOTAL_ROWS', 0))
                for i, col in enumerate(key_columns):
                    if col:
                        card = int(result_row.get(f"COL{i}_CARDINALITY", 0))
                        uniqueness = (card * 100.0 / total_rows) if total_rows > 0 else 0
                        cardinalities[col] = {
                            'cardinality': card,
                            'total_rows': total_rows,
                            'uniqueness_pct': round(uniqueness, 2)
                        }
            
            deterministic = validate_deterministic(rec, col_types, cardinalities)
            
            for col, data in cardinalities.items():
                log.info(f"    {col}: {data['cardinality']:,} distinct ({data['uniqueness_pct']}% unique)")
            log.info(f"    Deterministic: {deterministic['status']}")
            
            prepared.append({
                'rec': rec,
                'col_types': col_types,
                'cardinalities': cardinalities,
                'deterministic': deterministic,
                'error': None
            })
        except Exception as e:
            log.error(f"    Data gathering FAILED: {e}")
            prepared.append({
                'rec': rec,
                'col_types': {},
                'cardinalities': {},
                'deterministic': None,
                'error': str(e)
            })
    
    # Phase 2: Run CoCo SDK calls SEQUENTIALLY (SDK doesn't support parallel asyncio tasks)
    if not direct_mode:
        log.info(f"\n--- Phase 2: Running {total} CoCo validations ---")
        
        coco_results = []
        for i, item in enumerate(prepared, 1):
            if item['error'] or not item['deterministic']:
                coco_results.append(None)
                continue
            log.info(f"  [{i}/{total}] CoCo analyzing: {item['rec']['FULL_TABLE_NAME']}")
            try:
                prompt = build_coco_prompt(item['rec'], item['col_types'], item['cardinalities'], item['deterministic'])
                result = await call_coco_sdk(prompt, conn_name)
                coco_results.append(result)
                # Small delay between calls to avoid subprocess conflicts
                await asyncio.sleep(2)
            except Exception as e:
                log.error(f"  [{i}/{total}] CoCo call failed: {e}")
                coco_results.append(f"[CoCo error: {str(e)}]")
    else:
        coco_results = [None] * total
    
    # Phase 3: Merge results and update DB sequentially
    log.info(f"\n--- Phase 3: Writing results ---")
    validated = 0
    errors = 0
    
    for i, (item, coco_response) in enumerate(zip(prepared, coco_results)):
        rec = item['rec']
        full_table = rec['FULL_TABLE_NAME']
        
        if item['error']:
            update_validation_result(
                conn, full_table,
                deterministic_status="ERROR",
                deterministic_notes=f"Data gathering failed: {item['error']}",
                final_verdict="PENDING - Validation Error",
                verdict_reason=item['error']
            )
            errors += 1
            continue
        
        deterministic = item['deterministic']
        det_status = deterministic['status']
        det_notes = build_deterministic_notes(rec, deterministic)
        
        # Parse CoCo response
        coco_status = None
        coco_notes = coco_response
        coco_key = None
        coco_ddl = None
        
        if coco_response and not coco_response.startswith('[CoCo'):
            coco_overrides = parse_coco_overrides(coco_response)
            coco_status = coco_overrides.get('status')
            coco_key = coco_overrides.get('key')
            coco_ddl = coco_overrides.get('ddl')
            merge_mod = coco_overrides.get('merge_modification')
            
            # SAFEGUARD: Strip any NULL-heavy columns (>50%) from CoCo's suggested key
            if coco_key and item.get('cardinalities'):
                null_cols = [col for col, data in item['cardinalities'].items() if data.get('null_pct', 0) > 50]
                if null_cols:
                    for nc in null_cols:
                        if nc in coco_key:
                            coco_key = coco_key.replace(f', {nc}', '').replace(f'{nc}, ', '').replace(nc, '')
                            log.info(f"    Stripped NULL-heavy column '{nc}' from CoCo key")
                    # Clean up LINEAR() formatting
                    coco_key = re.sub(r'LINEAR\(\s*,\s*', 'LINEAR(', coco_key)
                    coco_key = re.sub(r',\s*\)', ')', coco_key)
                    coco_key = re.sub(r',\s*,', ',', coco_key)
                    if coco_key == 'LINEAR()':
                        coco_key = None
                    if coco_key:
                        coco_ddl = f"ALTER TABLE {full_table} CLUSTER BY {coco_key};"
        else:
            merge_mod = None
        
        # Final verdict
        final_verdict = coco_status or det_status
        final_key = coco_key or deterministic.get('modified_key') or f"LINEAR({rec['KEY_COL_1']}" + (f", {rec['KEY_COL_2']})" if rec.get('KEY_COL_2') else ")")
        final_ddl = coco_ddl or deterministic.get('modified_ddl') or f"ALTER TABLE {full_table} CLUSTER BY {final_key};"
        
        if coco_status and coco_status != det_status:
            verdict_reason = f"CoCo overrode deterministic ({det_status} -> {coco_status})"
        elif coco_status:
            verdict_reason = f"CoCo confirmed: {det_status}"
        else:
            verdict_reason = f"Deterministic only: {det_status}"
        
        # Append MERGE modification recommendation if detected
        if merge_mod:
            verdict_reason += f" | MERGE QUERY MODIFICATION: {merge_mod}"
            if coco_notes:
                coco_notes += f"\n\n--- MERGE ANALYSIS ---\n{merge_mod}"
            else:
                coco_notes = f"MERGE ANALYSIS: {merge_mod}"
        
        update_validation_result(
            conn, full_table,
            deterministic_status=det_status,
            deterministic_notes=det_notes,
            coco_status=coco_status,
            coco_notes=coco_notes,
            final_verdict=final_verdict,
            final_key=final_key,
            final_ddl=final_ddl,
            verdict_reason=verdict_reason,
            merge_modification=merge_mod
        )
        validated += 1
        log.info(f"  [{i+1}/{total}] {full_table} -> {final_verdict}")
    
    return (validated, errors)


# ============================================================================
# Main Orchestrator
# ============================================================================
PARALLEL_BATCH_SIZE = 5  # Number of CoCo calls to run in parallel

async def run_validation(batch_size: int = 10, direct_mode: bool = False,
                         connection_name: str = None, specific_table: str = None,
                         parallel: bool = True):
    """Main validation workflow: deterministic + CoCo hybrid with parallel execution."""

    log.info("=" * 80)
    log.info("CLUSTERING KEY VALIDATION (Hybrid: Deterministic + CoCo)")
    log.info(f"Mode: {'Direct (rule-based only)' if direct_mode else 'CoCo SDK + Deterministic'}")
    log.info(f"Execution: {'PARALLEL (batches of ' + str(PARALLEL_BATCH_SIZE) + ')' if parallel and not direct_mode else 'Sequential'}")
    log.info(f"Batch size: {batch_size}")
    log.info(f"Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log.info("=" * 80)

    if not direct_mode and not COCO_SDK_AVAILABLE:
        log.warning("CoCo SDK not available. Falling back to direct mode.")
        direct_mode = True

    conn_name = connection_name or CONNECTION_NAME
    conn = connect_snowflake(conn_name)

    try:
        # Step 1: Fetch pending recommendations
        recommendations = get_pending_recommendations(conn, batch_size, specific_table)

        if not recommendations:
            log.info("No pending recommendations found.")
            return

        total_validated = 0
        total_errors = 0

        if parallel and not direct_mode:
            # Parallel mode: process in batches of PARALLEL_BATCH_SIZE
            for batch_start in range(0, len(recommendations), PARALLEL_BATCH_SIZE):
                batch = recommendations[batch_start:batch_start + PARALLEL_BATCH_SIZE]
                log.info(f"\n{'='*40} BATCH {batch_start//PARALLEL_BATCH_SIZE + 1} ({len(batch)} tables) {'='*40}")
                validated, errors = await validate_parallel_batch(batch, conn, conn_name, direct_mode)
                total_validated += validated
                total_errors += errors
        else:
            # Sequential mode (direct or single table)
            for i, rec in enumerate(recommendations, 1):
                success, status = await validate_single_table(rec, conn, conn_name, direct_mode, i, len(recommendations))
                if success:
                    total_validated += 1
                else:
                    total_errors += 1

        # Step 8: Cross-environment consistency pass
        apply_cross_env_consistency(conn)

        # Summary
        log.info("\n" + "=" * 80)
        log.info("VALIDATION COMPLETE")
        log.info(f"  Validated: {total_validated}/{len(recommendations)}")
        log.info(f"  Errors: {total_errors}")
        log.info(f"  Completed: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        log.info("=" * 80)

    finally:
        conn.close()
        log.info("Connection closed.")


# ============================================================================
# CLI Entry Point
# ============================================================================
def main():
    parser = argparse.ArgumentParser(
        description="Validate clustering key recommendations using CoCo + deterministic rules"
    )
    parser.add_argument("--batch-size", type=int, default=10,
                        help="Number of recommendations to validate (default: 10)")
    parser.add_argument("--direct", action="store_true",
                        help="Use direct rule-based validation only (no CoCo SDK)")
    parser.add_argument("--sequential", action="store_true",
                        help="Run CoCo calls sequentially instead of parallel")
    parser.add_argument("--connection", type=str, default=None,
                        help="Snowflake connection name")
    parser.add_argument("--table", type=str, default=None,
                        help="Validate a specific table (FULL_TABLE_NAME)")
    parser.add_argument("--parallel-size", type=int, default=5,
                        help="Number of CoCo calls to run in parallel (default: 5)")

    args = parser.parse_args()

    global PARALLEL_BATCH_SIZE
    PARALLEL_BATCH_SIZE = args.parallel_size

    asyncio.run(run_validation(
        batch_size=args.batch_size,
        direct_mode=args.direct,
        connection_name=args.connection,
        specific_table=args.table,
        parallel=not args.sequential
    ))


if __name__ == "__main__":
    main()
