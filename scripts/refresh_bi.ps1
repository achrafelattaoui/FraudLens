param(
    [switch]$SkipMartExport
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

$venvPy = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $venvPy)) {
    $venvPy = "python"
}

Write-Host "=== FraudLens : Rafraîchissement du schéma BI (PostgreSQL) ===" -ForegroundColor Cyan

if (-not $SkipMartExport) {
    Write-Host "[1/2] Export du Data Mart Delta -> schéma PostgreSQL mart..."
    & $venvPy -m src.mart.export_mart_to_postgres
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Échec de src.mart.export_mart_to_postgres."
        exit 1
    }
}

Write-Host "[2/2] Export des tables et vues du schéma PostgreSQL bi..."
& $venvPy -m src.mart.export_bi
if ($LASTEXITCODE -ne 0) {
    Write-Error "Échec de src.mart.export_bi."
    exit 1
}

Write-Host "Rafraîchissement BI terminé. Vous pouvez actualiser Power BI Desktop (127.0.0.1:5432, rôle fraudlens_powerbi)." -ForegroundColor Green
exit 0
