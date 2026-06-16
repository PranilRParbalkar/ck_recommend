#!/usr/bin/env python3
"""
Clustering Key Recommendation - Full End-to-End Pipeline
=========================================================
Runs the complete workflow:
1. Generate recommendations from 30-day account usage (Steps 0-8)
2. Initialize validation table with auto-reject rules
3. Run CoCo SDK validation on top N candidates
"""

import snowflake.connector
import logging
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s'
)
log = logging.getLogger(__name__)

def run_sql_file(conn, file_path: Path, description: str):
    """Execute a SQL file against Snowflake."""
    log.info(f"Running: {description}")
    log.info(f"  File: {file_path}")
    
    sql_content = file_path.read_text()
    
    try:
        # Use execute_string on connection (not cursor) - handles multi-statement SQL correctly
        # (doesn't break on semicolons inside strings/CASE/etc)
        results = conn.execute_string(sql_content)
        
        stmt_count = 0
        for cursor in results:
            stmt_count += 1
            if stmt_count % 5 == 0:
                log.info(f"  Completed {stmt_count} statements...")
        
        log.info(f"  ✓ {description} complete ({stmt_count} statements)")
        
    except Exception as e:
        log.error(f"  ✗ Failed: {e}")
        raise

def main():
    import argparse
    parser = argparse.ArgumentParser(description='Run full clustering key recommendation pipeline')
    parser.add_argument('--top-n', type=int, default=3, help='Number of top candidates to validate (default: 3)')
    parser.add_argument('--connection', default='KIA94549.privatelink', help='Snowflake connection name')
    args = parser.parse_args()
    
    script_dir = Path(__file__).parent
    
    print("=" * 60)
    print("Clustering Key Recommendation Pipeline")
    print("=" * 60)
    print()
    
    # Connect to Snowflake
    log.info("Connecting to Snowflake...")
    conn = snowflake.connector.connect(
        connection_name=args.connection,
        client_session_keep_alive=True
    )
    
    try:
        # Step 1: Generate Recommendations
        print("[1/3] Generating recommendations from 30-day account usage")
        print("      (This may take 5-10 minutes)")
        run_sql_file(
            conn,
            script_dir / 'sql' / 'ClusteringKeyRec.sql',
            'Recommendation generation (Steps 0-8)'
        )
        print()
        
        # Step 2: Initialize Validation
        print("[2/3] Initializing validation table and applying auto-reject rules")
        run_sql_file(
            conn,
            script_dir / 'sql' / 'ValidateRecommendations.sql',
            'Validation initialization'
        )
        print()
        
        # Step 3: CoCo Validation
        print(f"[3/3] Running CoCo SDK validation on top {args.top_n} candidates")
        print("      (Browser SSO login may open)")
        
        conn.close()  # Close connection before spawning subprocess
        
        import subprocess
        result = subprocess.run(
            [
                sys.executable, '-B',
                str(script_dir / 'validation' / 'validate_with_coco.py'),
                '--batch-size', str(args.top_n)
            ],
            check=False
        )
        
        if result.returncode != 0:
            log.error("CoCo validation failed")
            sys.exit(1)
        
        # Step 4: Generate PDF Report
        print(f"[4/4] Generating PDF report...")
        result = subprocess.run(
            [sys.executable, '-B', str(script_dir / 'generate_report.py')],
            check=False
        )
        
        print()
        print("=" * 60)
        print("Pipeline Complete!")
        print("=" * 60)
        print()
        print("Results are in: ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS")
        print()
        print("Query to view validated results:")
        print("  SELECT FULL_TABLE_NAME, VERIFICATION_STATUS,")
        print("         COALESCE(MODIFIED_CLUSTERING_KEY, RECOMMENDED_CLUSTER_BY) AS final_key,")
        print("         EST_ANNUAL_SAVINGS_USD")
        print("  FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS")
        print("  WHERE VERIFICATION_STATUS != 'PENDING - Awaiting CoCo Validation'")
        print("  ORDER BY EST_ANNUAL_SAVINGS_USD DESC;")
        print()
        
    except Exception as e:
        log.error(f"Pipeline failed: {e}")
        sys.exit(1)
    finally:
        if conn:
            conn.close()

if __name__ == '__main__':
    main()
