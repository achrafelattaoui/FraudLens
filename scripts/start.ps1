param(
    [string[]]$Profils = @("base", "app"),
    [int]$TimeoutSeconds = 180
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

Write-Host "=== FraudLens : Démarrage des services ===" -ForegroundColor Cyan

# 1. Espace disque libre sur C: (>= 8 Go)
$freeGb = [math]::Round(((Get-PSDrive C).Free / 1GB), 2)
Write-Host ("[1/4] Espace libre sur C: : {0} Go" -f $freeGb)
if ($freeGb -lt 8.0) {
    Write-Error ("Espace insuffisant sur C: ({0} Go < 8 Go). Libérez de l'espace avant de démarrer." -f $freeGb)
    exit 1
}

# 2. Docker disponible
Write-Host "[2/4] Vérification de Docker..."
docker info *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Error "Docker Desktop ne répond pas. Démarrez Docker Desktop puis réessayez."
    exit 1
}

# 3. Java 17
Write-Host "[3/4] Vérification de Java 17..."
$javaOut = (cmd /c "java -version 2>&1") -join "`n"
if ($LASTEXITCODE -ne 0 -or $javaOut -notmatch 'version "17\.') {
    Write-Error "Java 17 introuvable dans le PATH. Installez Temurin 17 et configurez JAVA_HOME."
    exit 1
}

# 4. Démarrage dans l'ordre sans -v ni --build
$profileList = @()
foreach ($p in $Profils) {
    foreach ($sub in ($p -split ",")) {
        $trim = $sub.Trim()
        if ($trim) { $profileList += $trim }
    }
}
if ($profileList.Count -eq 0) { $profileList = @("base", "app") }

$composeArgs = @()
foreach ($p in $profileList) {
    $composeArgs += "--profile"
    $composeArgs += $p
}

Write-Host ("[4/4] Démarrage des profils ({0}) sans --build ni -v..." -f ($profileList -join ", "))
& docker compose @composeArgs up -d --no-build
if ($LASTEXITCODE -ne 0) {
    Write-Error "Échec de docker compose up -d --no-build."
    exit 1
}

# Attente de l'état healthy
$deadline = (Get-Date).AddSeconds($TimeoutSeconds)
$pending = @()
while ((Get-Date) -lt $deadline) {
    $psJson = & docker compose @composeArgs ps --format json 2>$null
    $items = @()
    foreach ($line in $psJson) {
        if ($line.Trim()) {
            try { $items += ($line | ConvertFrom-Json) } catch {}
        }
    }
    $pending = @()
    foreach ($it in $items) {
        $health = [string]$it.Health
        $state = [string]$it.State
        if ($state -eq "exited" -and $it.Service -eq "airflow-init") { continue }
        if ($health -and $health -ne "healthy") {
            $pending += "$($it.Service) ($health)"
        } elseif (-not $health -and $state -ne "running") {
            $pending += "$($it.Service) ($state)"
        }
    }
    if ($pending.Count -eq 0 -and $items.Count -gt 0) {
        break
    }
    Start-Sleep -Seconds 3
}

if ($pending.Count -gt 0) {
    Write-Warning ("Délai dépassé ({0}s). Services non prêts : {1}" -f $TimeoutSeconds, ($pending -join ", "))
}

# Tableau final
$addrMap = @{
    "postgres"          = "127.0.0.1:5432"
    "kafka"             = "127.0.0.1:9092"
    "auth"              = "http://127.0.0.1:8001"
    "api"               = "http://127.0.0.1:8000"
    "ui"                = "http://127.0.0.1:8501"
    "grafana"           = "http://127.0.0.1:3000"
    "debezium-connect"  = "http://127.0.0.1:8083"
    "airflow-webserver" = "http://127.0.0.1:8080"
}

$finalRows = @()
$psFinal = & docker compose @composeArgs ps --format json 2>$null
foreach ($line in $psFinal) {
    if ($line.Trim()) {
        try {
            $obj = $line | ConvertFrom-Json
            $svc = [string]$obj.Service
            $st = if ($obj.Health) { "$($obj.State) ($($obj.Health))" } else { [string]$obj.State }
            $addr = if ($addrMap.ContainsKey($svc)) { $addrMap[$svc] } else { "interne" }
            $finalRows += [PSCustomObject]@{
                Service = $svc
                Etat    = $st
                Adresse = $addr
            }
        } catch {}
    }
}

$finalRows | Format-Table -AutoSize
Write-Host "Interface FraudLens : http://127.0.0.1:8501" -ForegroundColor Green
if ($pending.Count -gt 0) { exit 1 }
exit 0
