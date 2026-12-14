<#
.SYNOPSIS
    Controle complet qualite, securite et reproductibilite du depot FraudLens (H3).
    Retourne un code de sortie non nul si un seul controle echoue.
#>

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$PythonBin = if (Test-Path $VenvPython) { $VenvPython } else { "python" }
$RuffBin = Join-Path $ProjectRoot ".venv\Scripts\ruff.exe"

Push-Location $ProjectRoot
try {
    $failures = 0

    Write-Host "========================================================================" -ForegroundColor Cyan
    Write-Host "AUDIT DEPOT FRAUDLENS (QUALITE, SECURITE, REPRODUCTIBILITE)" -ForegroundColor Cyan
    Write-Host "========================================================================" -ForegroundColor Cyan

    & $PythonBin -m scripts.check_repo
    if ($LASTEXITCODE -ne 0) { $failures++ }

    Write-Host "`n[8/9] Compilation Python complete (src, scripts, dags, tests)..." -ForegroundColor Cyan
    & $PythonBin -m compileall -q src scripts dags tests
    if ($LASTEXITCODE -ne 0) {
        Write-Host "  [ECHEC] Erreur de compilation Python." -ForegroundColor Red
        $failures++
    } else {
        Write-Host "  [OK] Compilation Python sans erreur." -ForegroundColor Green
    }

    Write-Host "`n[9/9] Analyse statique (ruff)..." -ForegroundColor Cyan
    if (Test-Path $RuffBin) {
        & $RuffBin check --isolated src scripts dags tests --select E9,F63,F7,F82,F841
        if ($LASTEXITCODE -ne 0) {
            Write-Host "  [ECHEC] ruff a detecte des erreurs critiques." -ForegroundColor Red
            $failures++
        } else {
            Write-Host "  [OK] ruff (E9,F63,F7,F82,F841) : 0 erreur." -ForegroundColor Green
        }
        & $RuffBin check --isolated src scripts dags tests --statistics | Out-Host
    } else {
        Write-Host "  [INFO] ruff non installe dans .venv." -ForegroundColor Yellow
    }

    if ($failures -gt 0) {
        Write-Host "`n[ECHEC GLOBAL] $failures controle(s) ont echoue." -ForegroundColor Red
        exit 1
    }
    Write-Host "`n[OK GLOBAL] Tous les controles du depot ont reussi." -ForegroundColor Green
}
finally {
    Pop-Location
}
