"""Send technical summary of the Clustering Key Recommendation Engine via Outlook."""
import subprocess
from datetime import datetime

RECIPIENT = "PranilRParbalkar@eaton.com"
SUBJECT = "Clustering Key Recommendation Engine - Technical Summary"

HTML_BODY = """<!DOCTYPE html>
<html><head><meta charset="UTF-8">
<style>
body{font-family:'Segoe UI',Arial,sans-serif;font-size:13px;color:#333;margin:30px;line-height:1.6}
h1{color:#1a5276;border-bottom:3px solid #2980b9;padding-bottom:8px;font-size:22px}
h2{color:#2c3e50;font-size:16px;margin-top:28px;border-left:4px solid #2980b9;padding-left:10px}
h3{color:#34495e;font-size:13px}
table{border-collapse:collapse;width:100%;margin:12px 0;font-size:12px}
th{background:#2c3e50;color:white;padding:8px;text-align:left}
td{border:1px solid #ddd;padding:7px}
tr:nth-child(even){background:#f8f9fa}
code{font-family:Consolas,monospace;font-size:11px;background:#f4f4f4;padding:2px 5px;border-radius:3px}
pre{background:#f4f4f4;padding:12px;border-radius:5px;font-family:Consolas,monospace;font-size:11px}
.flow{background:#eaf2f8;border:1px solid #aed6f1;border-radius:6px;padding:12px;font-family:Consolas,monospace;font-size:12px;margin:10px 0}
</style></head><body>
<h1>Clustering Key Recommendation Engine &mdash; Technical Summary</h1>
<p><strong>Generated:</strong> """ + datetime.now().strftime('%B %d, %Y') + """ &nbsp;|&nbsp; <strong>Account:</strong> ETN-KIA94549</p>

<h2>Overview</h2>
<p>An end-to-end automated pipeline that analyzes Snowflake account usage data to identify, score, validate, and report clustering key recommendations. Combines deterministic rule-based analysis with CoCo AI (Cortex Code SDK) verification.</p>
<div class="flow">ClusteringKeyRec.sql (Steps 0-8) &rarr; ValidateRecommendations.sql &rarr; validate_with_coco.py &rarr; generate_report.py<br>All coordinated by run_full_pipeline.py</div>

<h2>Phase 1: Candidate Selection (ClusteringKeyRec.sql)</h2>
<h3>Step 0 &mdash; Configuration</h3>
<p>Parameters in <code>CKR_CONFIG</code>: lookback 30 days, safety factor 0.75, credit rate $2.76, min table 100MB, TOP_N 50.</p>
<h3>Step 1 &mdash; Table Scan Metrics</h3>
<p>Source: <code>TABLE_PRUNING_HISTORY</code> + <code>TABLE_QUERY_PRUNING_HISTORY</code>. Computes partition scans, query counts, elapsed seconds, current pruning %. Min: 1,000 partitions scanned and 10 queries.</p>
<h3>Step 2 &mdash; Proportional Credit Attribution</h3>
<p>Source: <code>QUERY_ATTRIBUTION_HISTORY</code>. Credits split proportionally across tables based on partitions scanned per query, preventing double-counting.</p>
<h3>Step 3 &mdash; Column Filter Analysis</h3>
<p>Source: <code>COLUMN_QUERY_PRUNING_HISTORY</code>. Top 3 filter/join columns per table by scan volume. Deduplicated by column name (WHERE + JOIN aggregated).</p>
<h3>Step 4 &mdash; DML Churn Detection</h3>
<p>Source: <code>TABLE_DML_HISTORY</code>. Detects TRUNCATE/RELOAD (&gt;1 occurrence of bulk delete &gt;50% rows), HIGH_CHURN (10+ bulk deletes &gt;1M rows). Single-occurrence bulk deletes treated as one-time events (not disqualifying).</p>
<h3>Step 5 &mdash; Existing Clustering Key Check</h3>
<p>Source: <code>SNOWFLAKE.ACCOUNT_USAGE.TABLES</code>. Tables with existing clustering keys excluded.</p>
<h3>Step 6 &mdash; Elimination Rules</h3>
<table><tr><th>Classification</th><th>Condition</th></tr>
<tr><td>ALREADY_CLUSTERED</td><td>Has existing clustering key</td></tr>
<tr><td>TOO_SMALL</td><td>&lt; 100MB</td></tr>
<tr><td>STAGING_TABLE</td><td>Name ends with _STG, _STG1, _STG2, _STAGE, _INTM, _TMP, _TEMP</td></tr>
<tr><td>VARIANT_FILTER</td><td>Top filter column is VARIANT type</td></tr>
<tr><td>TRUNCATE_RELOAD</td><td>Periodic bulk reload pattern (&gt;1 occurrence) or &ge;5 reload ops</td></tr>
<tr><td>HIGH_CHURN</td><td>&ge;10 bulk delete operations (&gt;1M rows each)</td></tr>
<tr><td>EXTERNAL_TABLE</td><td>External table type</td></tr>
<tr><td>CANDIDATE</td><td>Passes all filters &mdash; enters scoring</td></tr>
</table>
<h3>Step 7 &mdash; Scoring &amp; Key Selection</h3>
<p>Top-2 most-queried filter columns (deduplicated) form the clustering key. Savings formula:</p>
<pre>est_annual_savings = (1 - prune_pct/100) x safety_factor x attributed_credits x credit_rate x 12</pre>
<p>Top 50 by savings selected. ALTER statement auto-generated.</p>
<h3>Step 8A &mdash; Enriched Final Recommendations</h3>
<p>Joins DML patterns, filter column stats, annualized savings into <code>CKR_FINAL_RECOMMENDATIONS</code>.</p>

<h2>Phase 2: Validation Initialization (ValidateRecommendations.sql)</h2>
<p><code>CREATE TABLE IF NOT EXISTS</code> + <code>INSERT INTO</code> with <code>RUN_DATE</code>. Each run appends 50 rows &mdash; full history preserved across runs.</p>

<h2>Phase 3: Validation (validate_with_coco.py)</h2>

<h3>Cortex Code Agent SDK &mdash; Introduction</h3>
<p>The <strong>Cortex Code Agent SDK</strong> (<code>cortex-code-agent-sdk</code>) is Snowflake&apos;s Python SDK for building agentic AI applications. It provides programmatic access to the same AI capabilities that power Cortex Code Desktop &mdash; including code analysis, SQL execution, file operations, and domain reasoning &mdash; all accessible via a Python API.</p>
<p>In this pipeline, the SDK is used to create an <strong>AI-powered validation agent</strong> that can:</p>
<ul>
<li>Receive structured prompts with pre-computed metrics (cardinality, query patterns, savings estimates)</li>
<li>Reason about Snowflake clustering best practices using a domain-enriched system prompt</li>
<li>Execute SQL queries against Snowflake to investigate alternative columns when recommendations are unsuitable</li>
<li>Return structured verdicts (APPROVED / MODIFY / REJECTED) with evidence-based reasoning</li>
</ul>

<h3>How the SDK is Used</h3>
<pre>
from cortex_code_agent_sdk import query, CortexCodeAgentOptions

options = CortexCodeAgentOptions(
    connection="KIA94549.privatelink",    # Snowflake connection
    max_turns=8,                          # Allow 3-5 SQL queries for investigation
    permission_mode="bypassPermissions",  # Unattended execution
    system_prompt=COCO_SYSTEM_PROMPT,     # Domain expertise injection
)

# Send prompt and stream response
async for message in query(prompt=validation_prompt, options=options):
    if isinstance(message, AssistantMessage):
        # Collect CoCo's analysis text
    elif isinstance(message, ResultMessage):
        # Capture final output
</pre>
<p>The SDK spawns the Cortex Code CLI (<code>cortex.exe</code>) as a subprocess and communicates via JSON streams. Each validation call costs approximately 0.02&ndash;0.05 credits. The CLI authenticates via the configured Snowflake connection (ExternalBrowser SSO).</p>

<h3>System Prompt (Domain Knowledge Injection)</h3>
<p>A comprehensive system prompt gives CoCo expert-level knowledge of:</p>
<ul>
<li><strong>Snowflake Clustering Principles:</strong> LINEAR syntax, max 3 columns, lowest cardinality first, TO_DATE() for timestamps, ideal cardinality range (10&ndash;10,000)</li>
<li><strong>Eaton Data Architecture:</strong> BRZ (Bronze/raw), SLV (Silver/cleaned), GLD (Gold/star schema) layer conventions</li>
<li><strong>Source Systems:</strong> SAP SLT tables (SLT_DELETE flags), Oracle EBS (SCHEMA_NAME discriminator), Salesforce, UNITY cross-system tables</li>
<li><strong>Column Naming Anti-Patterns:</strong> PK_*, SK_*, *_HK always unique; LEDGER_ID, BUKRS, WERKS usually low-cardinality</li>
</ul>
<h3>Data Gathering (Parallel)</h3>
<p>Cardinality queries submitted asynchronously via <code>cursor.execute_async()</code> using <code>APPROX_COUNT_DISTINCT</code> (HyperLogLog, ~2% error, 10&ndash;50&times; faster). NULL % checks detect data skew simultaneously.</p>
<h3>Deterministic Validation Rules</h3>
<table><tr><th>Rule</th><th>Condition</th><th>Action</th></tr>
<tr><td>High-cardinality col_1</td><td>&gt;95% unique AND good col_2</td><td>MODIFY &mdash; drop col_1, use col_2</td></tr>
<tr><td>High-cardinality col_1</td><td>&gt;95% unique AND no good col_2</td><td>REJECTED</td></tr>
<tr><td>NULL skew</td><td>&gt;80% NULL in key column</td><td>MODIFY &mdash; drop skewed column</td></tr>
<tr><td>Timestamp column</td><td>TIMESTAMP data type</td><td>MODIFY &mdash; wrap with TO_DATE()</td></tr>
<tr><td>Column order wrong</td><td>col_1 cardinality &gt; col_2 &times; 2</td><td>MODIFY &mdash; swap order</td></tr>
<tr><td>DML risk</td><td>UPSERT_HEAVY / DELETE_HEAVY</td><td>APPROVED WITH MONITORING</td></tr>
<tr><td>Domain match</td><td>Table in DOMAIN_KEYS dictionary</td><td>Suggest known SAP/Oracle key</td></tr>
</table>
<h3>CoCo SDK Validation</h3>
<p>Uses <code>cortex-code-agent-sdk</code> (spawns <code>cortex.exe</code> CLI). Structured prompt sent with all pre-computed data:</p>
<ul>
<li><strong>System prompt:</strong> Snowflake clustering expertise + Eaton data architecture (BRZ/SLV/GLD layers, SAP column patterns, anti-patterns like PK_ columns)</li>
<li><strong>Prompt content:</strong> Cardinalities, NULL%, query patterns, deterministic findings, domain hints, layer context</li>
<li><strong>CoCo tasks:</strong> Verify savings estimate, evaluate key quality, run targeted SQL for alternatives if needed, produce final verdict</li>
<li><strong>max_turns = 8:</strong> Allows 3&ndash;5 SQL queries for alternative column investigation</li>
<li><strong>Output:</strong> FINAL_STATUS, FINAL_KEY, FINAL_DDL extracted via regex from CoCo response</li>
</ul>
<p>CoCo can override deterministic decisions (upgrade REJECTED &rarr; MODIFY, or downgrade APPROVED &rarr; REJECTED with evidence). Final verdict = CoCo where available, deterministic otherwise.</p>
<h3>Cross-Environment Consistency</h3>
<p>PRD-validated decisions automatically propagated to matching QA/DEV tables.</p>

<h2>Phase 4: Report (generate_report.py)</h2>
<p>HTML report: summary KPIs + per-table cards with stats, DDL, deterministic notes, full CoCo analysis. Sent via Outlook.</p>

<h2>Key Design Decisions</h2>
<table><tr><th>Decision</th><th>Rationale</th></tr>
<tr><td>APPROX_COUNT_DISTINCT</td><td>10&ndash;50&times; faster; 2% error irrelevant for &gt;95% uniqueness threshold</td></tr>
<tr><td>Parallel async cardinality queries</td><td>All batch queries submitted simultaneously; collect when ready</td></tr>
<tr><td>Sequential CoCo calls</td><td>SDK task groups don&apos;t support concurrent query() from same process</td></tr>
<tr><td>Safety factor 0.75</td><td>Conservative estimate; not all avoidable IO translates to savings</td></tr>
<tr><td>History table (INSERT INTO)</td><td>RUN_DATE enables trend analysis and run comparison over time</td></tr>
<tr><td>Staging table exclusion</td><td>_STG/_INTM/_TMP volatile; clustering destroyed each load cycle</td></tr>
<tr><td>Single-occurrence bulk delete allowed</td><td>One-time migrations should not permanently disqualify tables</td></tr>
</table>

<h2>Key Snowflake Tables</h2>
<table><tr><th>Table</th><th>Description</th></tr>
<tr><td>ADMIN_DB.DUMMY.CKR_CONFIG</td><td>Configuration parameters</td></tr>
<tr><td>ADMIN_DB.DUMMY.CKR_STEP1_TABLE_SCANS</td><td>9,000+ candidate tables with scan metrics</td></tr>
<tr><td>ADMIN_DB.DUMMY.CKR_STEP3_COLUMN_FILTERS</td><td>Top 3 filter columns per table</td></tr>
<tr><td>ADMIN_DB.DUMMY.CKR_STEP4_DML_PATTERNS</td><td>DML churn statistics</td></tr>
<tr><td>ADMIN_DB.DUMMY.CKR_STEP6_ELIMINATIONS</td><td>All classified candidates + eliminations</td></tr>
<tr><td>ADMIN_DB.DUMMY.CKR_FINAL_RECOMMENDATIONS</td><td>Top 50 enriched candidates (current run)</td></tr>
<tr><td>ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS</td><td>Full history of validated recommendations (all runs)</td></tr>
</table>

<h2>Project Files (C:\\Users\\E0846478\\OneDrive - Eaton\\CK\\)</h2>
<table><tr><th>File</th><th>Role</th></tr>
<tr><td>sql/ClusteringKeyRec.sql</td><td>Steps 0&ndash;8: full recommendation engine</td></tr>
<tr><td>sql/ValidateRecommendations.sql</td><td>Initialize/append validation history table</td></tr>
<tr><td>validation/validate_with_coco.py</td><td>Deterministic + CoCo SDK validation loop</td></tr>
<tr><td>run_full_pipeline.py</td><td>End-to-end orchestrator (4 steps)</td></tr>
<tr><td>generate_report.py</td><td>HTML report generation + email</td></tr>
</table>

<p style="margin-top:30px;color:#888;font-size:11px;border-top:1px solid #ddd;padding-top:10px;">
Generated by Cortex Code (CoCo) &mdash; Snowflake AI Assistant
</p>
</body></html>"""


def send():
    try:
        import win32com.client
        outlook = win32com.client.Dispatch("Outlook.Application")
        mail = outlook.CreateItem(0)
        mail.To = RECIPIENT
        mail.Subject = SUBJECT
        mail.HTMLBody = HTML_BODY
        mail.Send()
        print(f"Email sent to {RECIPIENT}")
    except ImportError:
        ps = f'$o=New-Object -ComObject Outlook.Application;$m=$o.CreateItem(0);$m.To="{RECIPIENT}";$m.Subject="{SUBJECT}";$m.HTMLBody=Get-Content -Raw -Path "C:\\\\Users\\\\E0846478\\\\OneDrive - Eaton\\\\CK\\\\tech_summary_body.html";$m.Send();Write-Host "Sent"'
        with open(r"C:\Users\E0846478\OneDrive - Eaton\CK\tech_summary_body.html", "w", encoding="utf-8") as f:
            f.write(HTML_BODY)
        result = subprocess.run(["powershell", "-Command", ps], capture_output=True, text=True)
        if "Sent" in result.stdout:
            print(f"Email sent to {RECIPIENT}")
        else:
            print(f"Result: {result.stdout.strip()} | Error: {result.stderr.strip()}")
    except Exception as e:
        print(f"Failed: {e}")


if __name__ == '__main__':
    send()
