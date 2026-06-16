#!/usr/bin/env pwsh
# ============================================================================
# Clustering Key Recommendation - Full Pipeline
# ============================================================================
# This script runs the complete end-to-end pipeline:
# 1. Generate recommendations from 30-day account usage
# 2. Initialize validation table with auto-reject rules
# 3. Run CoCo SDK validation on top N candidates

param(
    [int]$TopN = 3,
    [string]$Connection = "KIA94549.privatelink"
)

$ErrorActionPreference = "Stop"

Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "Clustering Key Recommendation Pipeline" -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""

# Step 1: Generate Recommendations
Write-Host "[1/3] Generating recommendations from 30-day account usage..." -ForegroundColor Yellow
Write-Host "      (This may take 5-10 minutes)" -ForegroundColor Gray

snowsql -c $Connection -f "$PSScriptRoot\sql\ClusteringKeyRec.sql" -o output_format=psql -o friendly=false

if ($LASTEXITCODE -ne 0) {
    Write-Host "ERROR: Recommendation generation failed" -ForegroundColor Red
    exit 1
}

Write-Host "      ✓ Recommendations generated" -ForegroundColor Green
Write-Host ""

# Step 2: Initialize Validation
Write-Host "[2/3] Initializing validation table and applying auto-reject rules..." -ForegroundColor Yellow

snowsql -c $Connection -f "$PSScriptRoot\sql\ValidateRecommendations.sql" -o output_format=psql -o friendly=false

if ($LASTEXITCODE -ne 0) {
    Write-Host "ERROR: Validation initialization failed" -ForegroundColor Red
    exit 1
}

Write-Host "      ✓ Validation table created" -ForegroundColor Green
Write-Host ""

# Step 3: CoCo Validation
Write-Host "[3/3] Running CoCo SDK validation on top $TopN candidates..." -ForegroundColor Yellow
Write-Host "      (Browser SSO login may open)" -ForegroundColor Gray

python "$PSScriptRoot\validation\validate_with_coco.py" --batch-size $TopN

if ($LASTEXITCODE -ne 0) {
    Write-Host "ERROR: CoCo validation failed" -ForegroundColor Red
    exit 1
}

Write-Host "      ✓ Validation complete" -ForegroundColor Green
Write-Host ""

# Summary
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "Pipeline Complete!" -ForegroundColor Green
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Results are in: ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS" -ForegroundColor White
Write-Host ""
Write-Host "Query to view validated results:" -ForegroundColor Gray
Write-Host "  SELECT FULL_TABLE_NAME, VERIFICATION_STATUS," -ForegroundColor White
Write-Host "         COALESCE(MODIFIED_CLUSTERING_KEY, RECOMMENDED_CLUSTER_BY) AS final_key," -ForegroundColor White
Write-Host "         EST_ANNUAL_SAVINGS_USD" -ForegroundColor White
Write-Host "  FROM ADMIN_DB.DUMMY.CKR_VALIDATION_RESULTS" -ForegroundColor White
Write-Host "  WHERE VERIFICATION_STATUS != 'PENDING - Awaiting CoCo Validation'" -ForegroundColor White
Write-Host "  ORDER BY EST_ANNUAL_SAVINGS_USD DESC;" -ForegroundColor White
Write-Host ""
