<#
.SYNOPSIS
    Script unifié de démonstration FraudLens :
    1. Remet à zéro la base de démonstration (reset_demo --confirm, ENVIRONMENT=dev).
    2. Démarre les micro-services Docker nécessaires (base, cdc, bi, app, streaming).
    3. Enregistre le connecteur Debezium et lance un rejeu du jeu de test vers Kafka.
    4. Affiche les URLs d'accès et les commandes de création des comptes (saisie masquée).
#>

param(
    [string]$InputFile = "data/raw/sample_paysim.csv",
    [int]$ReplayLimit = 300,
    [int]$ReplayRate = 50,
    [int]$MinStep = 551
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$PythonBin = if (Test-Path $VenvPython) { $VenvPython } else { "python" }

Push-Location $ProjectRoot
try {
    $env:ENVIRONMENT = "dev"

    Write-Host "1/4 Remise à zéro des alertes de démonstration..." -ForegroundColor Cyan
    & $PythonBin -m scripts.reset_demo --confirm

    Write-Host "2/4 Démarrage des micro-services Docker (base, cdc, bi, app, streaming)..." -ForegroundColor Cyan
    docker compose --profile base --profile cdc --profile bi --profile app --profile streaming up -d

    Write-Host "3/4 Vérification du connecteur Debezium et rejeu de $ReplayLimit transactions (step >= $MinStep)..." -ForegroundColor Cyan
    & $PythonBin -m src.streaming.cdc_setup
    Start-Sleep -Seconds 10
    & $PythonBin -m src.ingestion.producer --file $InputFile --topic transactions_live --min-step $MinStep --limit $ReplayLimit --rate $ReplayRate

    $UiUrl = if ($env:FRAUDLENS_UI_ORIGIN) { $env:FRAUDLENS_UI_ORIGIN } else { "http://127.0.0.1:8501" }
    $ApiUrl = if ($env:FRAUDLENS_API_URL) { $env:FRAUDLENS_API_URL } else { "http://127.0.0.1:8000" }
    $GrafanaUrl = if ($env:GRAFANA_URL) { $env:GRAFANA_URL } else { "http://127.0.0.1:3000" }
    $AirflowUrl = if ($env:AIRFLOW_WEBSERVER_URL) { $env:AIRFLOW_WEBSERVER_URL } else { "http://127.0.0.1:8080" }

    Write-Host "`n4/4 Démonstration prête :" -ForegroundColor Green
    Write-Host "  - Interface Streamlit : $UiUrl"
    Write-Host "  - API FastAPI         : $ApiUrl/docs"
    Write-Host "  - Grafana             : $GrafanaUrl"
    Write-Host "  - Airflow (si actif)  : $AirflowUrl"
    Write-Host "`nComptes à créer (mots de passe saisis en mode masqué, aucun compte par défaut) :" -ForegroundColor Yellow
    Write-Host "  - Administrateur : $PythonBin -m src.api.create_admin"
    Write-Host "  - Analystes      : via l'interface Admin -> Utilisateurs (12 caractères min., changement obligatoire au 1er login)"
}
finally {
    Pop-Location
}
