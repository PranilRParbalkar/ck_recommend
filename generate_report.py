"""
Generate HTML report of Clustering Key Recommendations with CoCo Validation
and email it to the specified recipient.
"""

import snowflake.connector
import smtplib
import subprocess
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import datetime
from pathlib import Path


RECIPIENT = "PranilRParbalkar@eaton.com"


def generate_report():
    """Generate HTML report with summary + detailed CoCo analysis per table."""
    
    # Connect
    conn = snowflake.connector.connect(connection_name="KIA94549.privatelink")
    cursor = conn.cursor()
    cursor.execute("USE ROLE SYSADMIN")
    
    # Fetch validated results with CoCo notes (latest run only)
    cursor.execute("""
        SELECT FULL_TABLE_NAME, FINAL_VERDICT, FINAL_CLUSTERING_KEY, FINAL_ALTER_STATEMENT,
               DETERMINISTIC_STATUS, COCO_STATUS, VERDICT_REASON,
               est_annual_savings_usd, est_annual_hours_saved,
               size_gb, row_count, total_queries, prune_pct,
               KEY_COL_1, KEY_COL_2, dml_pattern_type, RANK,
               DETERMINISTIC_NOTES, COCO_NOTES, MERGE_MODIFICATION
        FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS
        WHERE FINAL_VERDICT IS NOT NULL
          AND BATCH_ID = (SELECT MAX(BATCH_ID) FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS)
        ORDER BY est_annual_savings_usd DESC
    """)
    validated = cursor.fetchall()
    
    # Fetch pending count (latest run)
    cursor.execute("""
        SELECT COUNT(*) AS pending, ROUND(SUM(est_annual_savings_usd), 0) AS pending_savings
        FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS
        WHERE FINAL_VERDICT IS NULL
          AND BATCH_ID = (SELECT MAX(BATCH_ID) FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS)
    """)
    pending_row = cursor.fetchone()
    pending_count = pending_row[0]
    pending_savings = float(pending_row[1] or 0)
    
    cursor.close()
    conn.close()
    
    # Calculate totals
    total_savings = sum(float(r[7] or 0) for r in validated)
    total_hours = sum(float(r[8] or 0) for r in validated)
    approved_count = sum(1 for r in validated if 'APPROVED' in (r[1] or '') and 'MONITORING' not in (r[1] or ''))
    modify_count = sum(1 for r in validated if 'MODIFY' in (r[1] or ''))
    monitoring_count = sum(1 for r in validated if 'MONITORING' in (r[1] or ''))
    rejected_count = sum(1 for r in validated if 'REJECTED' in (r[1] or ''))
    
    # Build HTML
    html = f"""<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<title>Clustering Key Recommendations - CoCo Validated</title>
<style>
    body {{ font-family: 'Segoe UI', Arial, sans-serif; margin: 30px; color: #333; font-size: 12px; line-height: 1.5; }}
    h1 {{ color: #1a5276; border-bottom: 3px solid #2980b9; padding-bottom: 10px; font-size: 22px; }}
    h2 {{ color: #2c3e50; margin-top: 35px; font-size: 17px; border-bottom: 1px solid #eee; padding-bottom: 5px; }}
    h3 {{ color: #34495e; font-size: 14px; margin-top: 25px; }}
    .summary-grid {{ display: grid; grid-template-columns: repeat(5, 1fr); gap: 12px; margin: 20px 0; }}
    .metric-card {{ background: #f8f9fa; border: 1px solid #dee2e6; border-radius: 8px; padding: 12px; text-align: center; }}
    .metric-value {{ font-size: 22px; font-weight: bold; color: #2980b9; }}
    .metric-label {{ font-size: 10px; color: #666; margin-top: 4px; }}
    table {{ border-collapse: collapse; width: 100%; margin: 15px 0; font-size: 10.5px; }}
    th {{ background: #2c3e50; color: white; padding: 8px 6px; text-align: left; }}
    td {{ border: 1px solid #ddd; padding: 6px; vertical-align: top; }}
    tr:nth-child(even) {{ background: #f8f9fa; }}
    .verdict-approved {{ color: #27ae60; font-weight: bold; }}
    .verdict-modify {{ color: #e67e22; font-weight: bold; }}
    .verdict-rejected {{ color: #e74c3c; font-weight: bold; }}
    .verdict-monitoring {{ color: #8e44ad; font-weight: bold; }}
    .ddl {{ font-family: 'Consolas', monospace; font-size: 10px; background: #f4f4f4; padding: 4px 8px; border-radius: 3px; word-break: break-all; display: block; margin: 5px 0; }}
    .detail-card {{ background: #fafafa; border: 1px solid #e0e0e0; border-radius: 8px; padding: 20px; margin: 20px 0; }}
    .detail-card h3 {{ margin-top: 0; color: #1a5276; }}
    .detail-header {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; }}
    .detail-stats {{ display: grid; grid-template-columns: repeat(6, 1fr); gap: 8px; margin: 10px 0; }}
    .detail-stat {{ text-align: center; padding: 5px; background: white; border-radius: 4px; border: 1px solid #eee; }}
    .detail-stat-value {{ font-weight: bold; font-size: 13px; }}
    .detail-stat-label {{ font-size: 9px; color: #888; }}
    .coco-analysis {{ background: white; border: 1px solid #d4edda; border-radius: 6px; padding: 15px; margin: 10px 0; white-space: pre-wrap; font-size: 11px; }}
    .det-notes {{ background: white; border: 1px solid #fff3cd; border-radius: 6px; padding: 10px; margin: 10px 0; font-size: 11px; }}
    .badge {{ display: inline-block; padding: 2px 8px; border-radius: 12px; font-size: 10px; font-weight: bold; }}
    .badge-approved {{ background: #d4edda; color: #155724; }}
    .badge-modify {{ background: #fff3cd; color: #856404; }}
    .badge-rejected {{ background: #f8d7da; color: #721c24; }}
    .badge-monitoring {{ background: #e2d5f1; color: #4a1a7a; }}
    .footer {{ margin-top: 40px; border-top: 1px solid #ddd; padding-top: 10px; color: #888; font-size: 9px; }}
    .toc {{ background: #f0f7ff; padding: 15px; border-radius: 6px; margin: 15px 0; }}
    .toc a {{ color: #2980b9; text-decoration: none; }}
    .toc a:hover {{ text-decoration: underline; }}
</style>
</head>
<body>

<h1>Clustering Key Recommendations Report</h1>
<p><strong>Generated:</strong> {datetime.now().strftime('%B %d, %Y at %H:%M')} | 
   <strong>Account:</strong> ETN-KIA94549 | 
   <strong>Analysis:</strong> 30-day window |
   <strong>Safety Factor:</strong> 0.75 |
   <strong>Validation:</strong> Deterministic + CoCo AI</p>

<div class="summary-grid">
    <div class="metric-card">
        <div class="metric-value">${total_savings:,.0f}</div>
        <div class="metric-label">Annual Savings (Validated)</div>
    </div>
    <div class="metric-card">
        <div class="metric-value">{total_hours:,.0f} hrs</div>
        <div class="metric-label">Query Time Saved / Year</div>
    </div>
    <div class="metric-card">
        <div class="metric-value">{len(validated)}</div>
        <div class="metric-label">Tables Validated</div>
    </div>
    <div class="metric-card">
        <div class="metric-value">{pending_count}</div>
        <div class="metric-label">Pending</div>
    </div>
    <div class="metric-card">
        <div class="metric-value">${total_savings + pending_savings:,.0f}</div>
        <div class="metric-label">Total Opportunity</div>
    </div>
</div>

<p>
    <span class="badge badge-approved">{approved_count} Approved</span>
    <span class="badge badge-monitoring">{monitoring_count} Approved w/ Monitoring</span>
    <span class="badge badge-modify">{modify_count} Modify Key</span>
    <span class="badge badge-rejected">{rejected_count} Rejected</span>
</p>

<h2>Summary Table</h2>
<table>
<tr>
    <th>#</th>
    <th>Table</th>
    <th>Verdict</th>
    <th>Final Clustering Key</th>
    <th>$/Year</th>
    <th>Hours/Yr</th>
    <th>Size GB</th>
    <th>Queries/30d</th>
    <th>Prune %</th>
    <th>DML</th>
</tr>
"""
    
    for i, row in enumerate(validated, 1):
        full_table = row[0]
        verdict = row[1] or ''
        final_key = row[2] or ''
        savings = float(row[7] or 0)
        hours = float(row[8] or 0)
        size = float(row[9] or 0)
        queries = row[11] or 0
        prune = float(row[12] or 0)
        dml = row[15] or ''
        
        if 'MONITORING' in verdict:
            verdict_class = 'verdict-monitoring'
        elif 'APPROVED' in verdict:
            verdict_class = 'verdict-approved'
        elif 'MODIFY' in verdict:
            verdict_class = 'verdict-modify'
        else:
            verdict_class = 'verdict-rejected'
        
        html += f"""<tr>
    <td>{i}</td>
    <td><a href="#table-{i}">{full_table}</a></td>
    <td class="{verdict_class}">{verdict}</td>
    <td class="ddl">{final_key}</td>
    <td>${savings:,.0f}</td>
    <td>{hours:,.0f}</td>
    <td>{size:,.1f}</td>
    <td>{queries:,}</td>
    <td>{prune:.1f}%</td>
    <td>{dml}</td>
</tr>
"""
    
    html += "</table>"
    
    # Detailed CoCo Analysis Section
    html += """
<h2>Detailed Analysis Per Table</h2>
<p>Each table below shows the deterministic validation results followed by the CoCo AI verification analysis.</p>
"""
    
    for i, row in enumerate(validated, 1):
        full_table = row[0]
        verdict = row[1] or ''
        final_key = row[2] or ''
        det_status = row[4] or ''
        coco_status = row[5] or ''
        verdict_reason = row[6] or ''
        savings = float(row[7] or 0)
        hours = float(row[8] or 0)
        size = float(row[9] or 0)
        row_count = int(row[10] or 0)
        queries = int(row[11] or 0)
        prune = float(row[12] or 0)
        key1 = row[13] or ''
        key2 = row[14] or ''
        dml = row[15] or ''
        det_notes = row[17] or ''
        coco_notes = row[18] or ''
        merge_mod = row[19] or ''
        
        # Badge class
        if 'MONITORING' in verdict:
            badge_class = 'badge-monitoring'
        elif 'APPROVED' in verdict:
            badge_class = 'badge-approved'
        elif 'MODIFY' in verdict:
            badge_class = 'badge-modify'
        else:
            badge_class = 'badge-rejected'
        
        # Clean CoCo notes (remove duplicate FINAL_STATUS lines from display)
        coco_display = coco_notes
        for tag in ['FINAL_STATUS:', 'FINAL_KEY:', 'FINAL_DDL:']:
            if tag in coco_display:
                coco_display = coco_display[:coco_display.rfind(tag)].rstrip()
        
        html += f"""
<div class="detail-card" id="table-{i}">
    <div class="detail-header">
        <h3>{i}. {full_table}</h3>
        <span class="badge {badge_class}">{verdict}</span>
    </div>
    
    <div class="detail-stats">
        <div class="detail-stat"><div class="detail-stat-value">${savings:,.0f}</div><div class="detail-stat-label">Savings/yr</div></div>
        <div class="detail-stat"><div class="detail-stat-value">{hours:,.0f} hrs</div><div class="detail-stat-label">Time saved</div></div>
        <div class="detail-stat"><div class="detail-stat-value">{size:,.1f} GB</div><div class="detail-stat-label">Table size</div></div>
        <div class="detail-stat"><div class="detail-stat-value">{row_count:,}</div><div class="detail-stat-label">Rows</div></div>
        <div class="detail-stat"><div class="detail-stat-value">{queries:,}</div><div class="detail-stat-label">Queries/30d</div></div>
        <div class="detail-stat"><div class="detail-stat-value">{prune:.1f}%</div><div class="detail-stat-label">Current prune</div></div>
    </div>
    
    <p><strong>Original Keys:</strong> {key1}, {key2} | <strong>DML:</strong> {dml} | <strong>Verdict Reason:</strong> {verdict_reason}</p>
    <code class="ddl">{f'ALTER TABLE {full_table} CLUSTER BY {final_key};' if final_key and 'REJECTED' not in verdict else 'No clustering recommended'}</code>
"""
        
        if det_notes:
            html += f"""
    <details>
        <summary><strong>Deterministic Validation</strong> ({det_status})</summary>
        <div class="det-notes">{det_notes}</div>
    </details>
"""
        
        if coco_display and len(coco_display) > 10:
            html += f"""
    <details open>
        <summary><strong>CoCo AI Analysis</strong> ({coco_status or 'N/A'})</summary>
        <div class="coco-analysis">{coco_display}</div>
    </details>
"""
        elif not coco_notes:
            html += """
    <p><em>CoCo analysis: Not available (cross-env alignment or direct mode)</em></p>
"""
        
        if merge_mod:
            html += f"""
    <details open>
        <summary><strong>MERGE Query Modification Required</strong></summary>
        <div class="merge-analysis" style="background:#fff3cd;padding:10px;border-left:4px solid #ffc107;margin:8px 0;font-family:monospace;white-space:pre-wrap;">{merge_mod}</div>
    </details>
"""
        
        html += "</div>\n"
    
    # Footer
    html += f"""
<div class="footer">
    <p><strong>Methodology:</strong> 30-day ACCOUNT_USAGE analysis → Proportional credit attribution → 
    Column filter ranking (COLUMN_QUERY_PRUNING_HISTORY) → Deterministic validation (APPROX_COUNT_DISTINCT cardinality, 
    NULL skew, timestamps, column order) → CoCo AI verification (domain knowledge, distribution analysis, alternative key suggestion)</p>
    <p>Generated by Clustering Key Recommendation Engine | Validated by Cortex Code (CoCo) SDK v1.0.2</p>
</div>
</body>
</html>"""
    
    # Write HTML
    output_dir = Path(__file__).parent
    report_name = f"CK_Recommendations_Report_{datetime.now().strftime('%Y%m%d')}"
    html_path = output_dir / f"{report_name}.html"
    html_path.write_text(html, encoding='utf-8')
    print(f"HTML report generated: {html_path}")
    
    # Send via Outlook
    send_via_outlook(str(html_path), html, report_name)


def send_via_outlook(html_path: str, html_content: str, report_name: str):
    """Send report via Outlook COM automation (Windows)."""
    try:
        import win32com.client
        outlook = win32com.client.Dispatch("Outlook.Application")
        mail = outlook.CreateItem(0)
        mail.To = RECIPIENT
        mail.Subject = f"Clustering Key Recommendations - {datetime.now().strftime('%B %d, %Y')}"
        mail.HTMLBody = html_content
        mail.Attachments.Add(html_path)
        mail.Send()
        print(f"Email sent to {RECIPIENT}")
    except ImportError:
        print("win32com not available. Trying PowerShell/Outlook method...")
        send_via_powershell(html_path, report_name)
    except Exception as e:
        print(f"Outlook COM failed: {e}")
        print(f"Report saved at: {html_path}")
        print(f"Please manually email to {RECIPIENT}")


def send_via_powershell(html_path: str, report_name: str):
    """Fallback: open Outlook with attachment via PowerShell."""
    ps_script = f"""
$outlook = New-Object -ComObject Outlook.Application
$mail = $outlook.CreateItem(0)
$mail.To = "{RECIPIENT}"
$mail.Subject = "Clustering Key Recommendations - {datetime.now().strftime('%B %d, %Y')}"
$mail.Attachments.Add("{html_path}")
$mail.HTMLBody = Get-Content "{html_path}" -Raw
$mail.Send()
Write-Host "Email sent to {RECIPIENT}"
"""
    try:
        result = subprocess.run(
            ["powershell", "-Command", ps_script],
            capture_output=True, text=True
        )
        if result.returncode == 0:
            print(f"Email sent to {RECIPIENT}")
        else:
            print(f"PowerShell email failed: {result.stderr}")
            print(f"Report saved at: {html_path}")
    except Exception as e:
        print(f"Email send failed: {e}")
        print(f"Report saved at: {html_path}")


if __name__ == '__main__':
    generate_report()
