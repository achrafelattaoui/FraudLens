<#
.SYNOPSIS
    Script unifié de démonstration FraudLens :
    1. Remet à zéro la démonstration (reset_demo --confirm, ENVIRONMENT=dev).
    2. Démarre les micro-services Docker nécessaires sans -v (base, cdc, bi, app, streaming).
    3. Vérifie le connecteur Debezium, attend le démarrage du scoring, et rejoue 500 transactions à 20 msg/s.
    4. Attend la création des alertes dans PostgreSQL, mesure la durée totale et affiche les accès.
#>

param(
    [string]$InputFile = "",
    [int]$ReplayLimit = 500,
    [int]$ReplayRate = 20,
    [int]$MinStep = 551,
    [int]$WaitScoringTimeoutSec = 60,
    [int]$WaitAlertsTimeoutSec = 90
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$PythonBin = if (Test-Path $VenvPython) { $VenvPython } else { "python" }
$DemoTimer = [System.Diagnostics.Stopwatch]::StartNew()

Push-Location $ProjectRoot
try {
    $env:ENVIRONMENT = "dev"

    if (-not $InputFile) {
        if (Test-Path "data/raw/paysim_sample.csv") {
            $InputFile = "data/raw/paysim_sample.csv"
        } else {
            $InputFile = "data/raw/sample_paysim.csv"
        }
    }

    Write-Host "1/5 Arrêt des jobs streaming et remise à zéro de la démonstration (PostgreSQL, mart applicatif, CDC brut)..." -ForegroundColor Cyan
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    docker compose stop scoring cdc-job 2>&1 | Out-Null
    $ErrorActionPreference = $prevEap
    & $PythonBin -m scripts.reset_demo --confirm
    if ($LASTEXITCODE -ne 0) { throw "Échec reset_demo (code $LASTEXITCODE)." }

    Write-Host "2/5 Démarrage des micro-services Docker nécessaires sans -v..." -ForegroundColor Cyan
    $composeStartIso = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    docker compose --profile base --profile cdc --profile bi --profile app --profile streaming up -d
    $dcExit = $LASTEXITCODE
    $ErrorActionPreference = $prevEap
    if ($dcExit -ne 0) { throw "Échec démarrage Docker Compose (code $dcExit)." }

    Write-Host "3/5 Vérification Debezium et attente du micro-service streaming (scoring_job)..." -ForegroundColor Cyan
    & $PythonBin -m src.streaming.cdc_setup
    if ($LASTEXITCODE -ne 0) { throw "Échec cdc_setup (code $LASTEXITCODE)." }

    $scoringReady = $false
    $scoreDeadline = (Get-Date).AddSeconds($WaitScoringTimeoutSec)
    while ((Get-Date) -lt $scoreDeadline) {
        $prevEap = $ErrorActionPreference
        $ErrorActionPreference = "Continue"
        $logs = (docker logs fraudlens-scoring --since $composeStartIso --tail 200 2>&1 | Out-String)
        $ErrorActionPreference = $prevEap
        if ($logs -match "Démarrage du streaming de scoring|Python Server ready to receive messages") {
            $scoringReady = $true
            break
        }
        Start-Sleep -Seconds 3
    }
    if (-not $scoringReady) {
        Write-Warning "fraudlens-scoring n'a pas encore affiché le démarrage du flux après ${WaitScoringTimeoutSec}s."
    } else {
        Write-Host "[OK] fraudlens-scoring prêt à ingérer." -ForegroundColor Green
    }

    Write-Host "4/5 Rejeu de $ReplayLimit transactions depuis '$InputFile' à $ReplayRate msg/s (step >= $MinStep)..." -ForegroundColor Cyan
    & $PythonBin -m src.ingestion.producer --file $InputFile --topic transactions_live --min-step $MinStep --limit $ReplayLimit --rate $ReplayRate
    if ($LASTEXITCODE -ne 0) { throw "Échec producteur Kafka (code $LASTEXITCODE)." }

    Write-Host "5/5 Attente des alertes générées par le micro-service streaming (timeout ${WaitAlertsTimeoutSec}s)..." -ForegroundColor Cyan
    $alertCount = 0
    $deadline = (Get-Date).AddSeconds($WaitAlertsTimeoutSec)
    while ((Get-Date) -lt $deadline) {
        $rawCnt = & $PythonBin -c "from dotenv import load_dotenv; load_dotenv(); from src.common.db import get_connection
with get_connection() as c:
    print(c.execute('SELECT COUNT(*) AS n FROM alerts').fetchone()['n'])"
        if ($LASTEXITCODE -eq 0 -and [int]($rawCnt.Trim()) -gt 0) {
            $alertCount = [int]($rawCnt.Trim())
            break
        }
        Start-Sleep -Seconds 3
    }
    if ($alertCount -le 0) {
        Write-Warning "Aucune alerte détectée dans PostgreSQL après ${WaitAlertsTimeoutSec}s (vérifier logs de fraudlens-scoring)."
    } else {
        Write-Host "[OK] $alertCount alerte(s) disponible(s) dans PostgreSQL." -ForegroundColor Green
    }

    $UiUrl = if ($env:FRAUDLENS_UI_ORIGIN) { $env:FRAUDLENS_UI_ORIGIN } else { "http://127.0.0.1:8501" }
    $ApiUrl = if ($env:FRAUDLENS_API_URL) { $env:FRAUDLENS_API_URL } else { "http://127.0.0.1:8000" }
    $GrafanaUrl = if ($env:GRAFANA_URL) { $env:GRAFANA_URL } else { "http://127.0.0.1:3000" }
    $AirflowUrl = if ($env:AIRFLOW_WEBSERVER_URL) { $env:AIRFLOW_WEBSERVER_URL } else { "http://127.0.0.1:8080" }

    $DemoTimer.Stop()
    Write-Host ("`nDémonstration prête — Durée totale mesurée : {0:N1} s" -f $DemoTimer.Elapsed.TotalSeconds) -ForegroundColor Green
    Write-Host "  - Interface Streamlit : $UiUrl"
    Write-Host "  - API FastAPI         : $ApiUrl/docs"
    Write-Host "  - Grafana             : $GrafanaUrl"
    Write-Host "  - Airflow (si actif)  : $AirflowUrl"
    Write-Host "`nComptes à créer (mots de passe saisis en mode masqué, jamais affichés ; aucun compte par défaut) :" -ForegroundColor Yellow
    Write-Host "  - 1 administrateur (rôle admin) : $PythonBin -m src.api.create_admin"
    Write-Host "  - 2 analystes (rôle analyst)    : via l'interface Admin -> Utilisateurs (12 caractères min., changement obligatoire au 1er login)"
}
finally {
    Pop-Location
}
