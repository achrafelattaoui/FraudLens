<#
.SYNOPSIS
    Script unifié de démonstration FraudLens :
    - Vérifie >= 8 Go libres sur C: et affiche la mémoire RAM disponible (refus sinon).
    - Aucun --build : utilise uniquement les images existantes sans -v.
    - Supporte -Rapide (200 transactions, sans redémarrage inutile des services déjà sains, tout en
      exécutant TOUJOURS reset_demo pour éviter tout mart périmé).
#>

param(
    [string]$InputFile = "",
    [int]$ReplayLimit = 500,
    [int]$ReplayRate = 20,
    [int]$MinStep = 551,
    [int]$WaitScoringTimeoutSec = 60,
    [int]$WaitAlertsTimeoutSec = 90,
    [switch]$Rapide,
    [switch]$SetupAccounts
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$PythonBin = if (Test-Path $VenvPython) { $VenvPython } else { "python" }
$DemoTimer = [System.Diagnostics.Stopwatch]::StartNew()

Push-Location $ProjectRoot
try {
    $env:ENVIRONMENT = "dev"

    # 0. Garde-fou disque (>= 8 Go libres sur C:) et affichage mémoire libre
    $driveC = [System.IO.DriveInfo]::GetDrives() | Where-Object { $_.Name -eq "C:\" }
    $freeDiskGo = [math]::Round($driveC.AvailableFreeSpace / 1e9, 2)
    $freeDiskGiB = [math]::Round($driveC.AvailableFreeSpace / 1GB, 2)
    $freeRamStr = "indisponible"
    try {
        Add-Type -AssemblyName Microsoft.VisualBasic -ErrorAction SilentlyContinue
        $ci = New-Object Microsoft.VisualBasic.Devices.ComputerInfo
        $freeRamStr = ("{0:N2} Go / {1:N2} Go" -f ($ci.AvailablePhysicalMemory / 1e9), ($ci.TotalPhysicalMemory / 1e9))
    } catch { }
    Write-Host ("Ressources au démarrage : C: libre = {0:N2} Go ({1:N2} GiB) | RAM libre = {2}" -f $freeDiskGo, $freeDiskGiB, $freeRamStr) -ForegroundColor White
    if ($freeDiskGo -lt 8.0) {
        throw ("REFUS DE DÉMARRAGE : espace libre insuffisant sur C: ({0:N2} Go < 8,00 Go requis)." -f $freeDiskGo)
    }

    if ($Rapide -and -not $PSBoundParameters.ContainsKey("ReplayLimit")) {
        $ReplayLimit = 200
    }

    if (-not $InputFile) {
        if (Test-Path "data/raw/paysim_sample.csv") {
            $InputFile = "data/raw/paysim_sample.csv"
        } else {
            $InputFile = "data/raw/sample_paysim.csv"
        }
    }

    Write-Host "1/5 Arrêt du consommateur CDC et remise à zéro obligatoire (reset_demo --confirm)..." -ForegroundColor Cyan
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    if ($Rapide) {
        # En mode -Rapide, on garde scoring et les services déjà sains actifs ; seul cdc-job est arrêté pendant reset_demo.
        docker compose stop cdc-job 2>&1 | Out-Null
    } else {
        docker compose stop scoring cdc-job 2>&1 | Out-Null
    }
    $ErrorActionPreference = $prevEap

    & $PythonBin -m scripts.reset_demo --confirm
    if ($LASTEXITCODE -ne 0) { throw "Échec reset_demo (code $LASTEXITCODE)." }

    Write-Host "2/5 Démarrage / vérification des micro-services Docker nécessaires (sans -v ni --build)..." -ForegroundColor Cyan
    $composeStartIso = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
    $prevEap = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    if ($Rapide) {
        docker compose --profile base --profile cdc --profile bi --profile app --profile streaming up -d --no-recreate
    } else {
        docker compose --profile base --profile cdc --profile bi --profile app --profile streaming up -d
    }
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
        if ($Rapide) {
            $logs = (docker logs fraudlens-scoring --tail 200 2>&1 | Out-String)
        } else {
            $logs = (docker logs fraudlens-scoring --since $composeStartIso --tail 200 2>&1 | Out-String)
        }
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
with get_connection(role='scoring') as c:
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
    $AuthUrl = if ($env:FRAUDLENS_AUTH_URL) { $env:FRAUDLENS_AUTH_URL } else { "http://127.0.0.1:8001" }
    $GrafanaUrl = if ($env:GRAFANA_URL) { $env:GRAFANA_URL } else { "http://127.0.0.1:3000" }
    $AirflowUrl = if ($env:AIRFLOW_WEBSERVER_URL) { $env:AIRFLOW_WEBSERVER_URL } else { "http://127.0.0.1:8080" }

    if ($SetupAccounts) {
        Write-Host "`nCréation des comptes (2 administrateurs principal/secours + 2 analystes dont 1 via inscription)..." -ForegroundColor Cyan
        & $PythonBin -m src.api.setup_demo_accounts
        if ($LASTEXITCODE -ne 0) { throw "Échec setup_demo_accounts (code $LASTEXITCODE)." }
    }

    $DemoTimer.Stop()
    Write-Host ("`nDémonstration prête — Durée totale mesurée : {0:N1} s" -f $DemoTimer.Elapsed.TotalSeconds) -ForegroundColor Green
    Write-Host "  - Interface Streamlit : $UiUrl"
    Write-Host "  - Auth Microservice   : $AuthUrl/health"
    Write-Host "  - API FastAPI         : $ApiUrl/docs"
    Write-Host "  - Grafana             : $GrafanaUrl"
    Write-Host "  - Airflow (si actif)  : $AirflowUrl"
    Write-Host "`nComptes de démonstration (mots de passe saisis en mode masqué, jamais affichés ; préservés par reset_demo) :" -ForegroundColor Yellow
    Write-Host "  - Création guidée (2 admins + 2 analystes dont 1 inscrit) : .\scripts\demo.ps1 -Rapide -SetupAccounts (ou $PythonBin -m src.api.setup_demo_accounts)"
    Write-Host "  - Premier administrateur seul : $PythonBin -m src.api.create_admin | Secours verrouillage : $PythonBin -m src.api.reset_admin_password"
}
finally {
    Pop-Location
}
