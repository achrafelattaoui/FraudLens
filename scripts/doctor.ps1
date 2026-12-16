$ErrorActionPreference = "Continue"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

$failures = 0

function Report-Check {
    param(
        [string]$Name,
        [bool]$Ok,
        [string]$Detail,
        [string]$Fix = ""
    )
    if ($Ok) {
        Write-Host ("[OK]    {0,-28} : {1}" -f $Name, $Detail) -ForegroundColor Green
    } else {
        $script:failures += 1
        Write-Host ("[ECHEC] {0,-28} : {1}" -f $Name, $Detail) -ForegroundColor Red
        if ($Fix) {
            Write-Host ("        -> Correction : {0}" -f $Fix) -ForegroundColor Yellow
        }
    }
}

Write-Host "=== FraudLens Doctor (Diagnostic complet) ===" -ForegroundColor Cyan

# 1. Espace libre sur C:
$freeGb = [math]::Round(((Get-PSDrive C).Free / 1GB), 2)
Report-Check "Espace disque C:" ($freeGb -ge 8.0) ("{0} Go libres" -f $freeGb) "Libérez de l'espace sur C: (>= 8 Go requis)."

# 2. Docker démarré
docker info *> $null
$dockerOk = ($LASTEXITCODE -eq 0)
Report-Check "Docker Daemon" $dockerOk ($(if ($dockerOk) { "Actif" } else { "Inactif" })) "Démarrez Docker Desktop."

# 3. Java 17 et JAVA_HOME
$javaOut = (cmd /c "java -version 2>&1") -join " "
$javaHome = [string]$env:JAVA_HOME
$javaOk = ($javaOut -match 'version "17\.') -and (-not [string]::IsNullOrWhiteSpace($javaHome)) -and (Test-Path $javaHome)
Report-Check "Java 17 & JAVA_HOME" $javaOk ("JAVA_HOME={0}" -f $(if ($javaHome) { $javaHome } else { "non défini" })) "Installez Temurin 17 et définissez JAVA_HOME."

# 4. HADOOP_HOME et winutils exécutable
$hadoopHome = [string]$env:HADOOP_HOME
$winutils = if ($hadoopHome) { Join-Path $hadoopHome "bin\winutils.exe" } else { "" }
$winOk = ($hadoopHome -ne "") -and (Test-Path $winutils)
if ($winOk) {
    cmd /c "`"$winutils`" ls `"$ProjectRoot`" >nul 2>&1"
    $winOk = ($LASTEXITCODE -eq 0)
}
Report-Check "HADOOP_HOME & winutils" $winOk ($(if ($winOk) { $winutils } else { "Absent ou non exécutable" })) "Définissez HADOOP_HOME avec bin\winutils.exe fonctionnel."

# 5. Environnement .venv sain (pip check)
$venvPy = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$venvOk = Test-Path $venvPy
if ($venvOk) {
    $pipOut = & $venvPy -m pip check 2>&1
    $venvOk = ($LASTEXITCODE -eq 0)
    $pipMsg = if ($venvOk) { "pip check sans conflit" } else { ($pipOut -join "; ") }
} else {
    $pipMsg = ".venv introuvable"
}
Report-Check "Environnement .venv" $venvOk $pipMsg "Recréez .venv avec requirements.txt et vérifiez pip check."

# 6. Résolution de localhost (recommande 127.0.0.1)
$localhostWarning = $false
try {
    $ips = [System.Net.Dns]::GetHostAddresses("localhost") | ForEach-Object { $_.IPAddressToString }
    $hasIpv6First = ($ips.Count -gt 0 -and $ips[0] -eq "::1")
    $envLocalhost = $false
    if (Test-Path ".env") {
        $envLines = Get-Content ".env" | Where-Object { $_ -match "^\s*[A-Z0-9_]+=.*localhost" -and $_ -notmatch "^\s*#" }
        if ($envLines.Count -gt 0) { $envLocalhost = $true }
    }
    $localhostWarning = $envLocalhost
    $locMsg = "Résolu en $($ips -join ', ')" + $(if ($hasIpv6First) { " (IPv6 ::1 prioritaire : utilisez 127.0.0.1)" } else { "" })
    Report-Check "Résolution localhost" (-not $localhostWarning) $locMsg "Remplacez 'localhost' par '127.0.0.1' dans .env pour éviter les délais IPv6."
} catch {
    Report-Check "Résolution localhost" $false "Erreur DNS" "Vérifiez le fichier hosts et utilisez 127.0.0.1."
}

# 7. Ports 127.0.0.1
$expectedPorts = @(5432, 9092, 8000, 8001, 8501)
$openPorts = @()
$closedPorts = @()
foreach ($pt in $expectedPorts) {
    $tcp = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $tcp.BeginConnect("127.0.0.1", $pt, $null, $null)
        $ok = $iar.AsyncWaitHandle.WaitOne(1000, $false)
        if ($ok -and $tcp.Connected) {
            $tcp.EndConnect($iar)
            $openPorts += $pt
        } else {
            $closedPorts += $pt
        }
    } catch {
        $closedPorts += $pt
    } finally {
        $tcp.Dispose()
    }
}
Report-Check "Ports 127.0.0.1" ($closedPorts.Count -eq 0) ("Ouverts: $($openPorts -join ',') | Fermés: $($closedPorts -join ',')") "Démarrez les services avec .\scripts\start.ps1."

# 8. Services healthy
$unhealthy = @()
if ($dockerOk) {
    $psLines = docker compose --profile all ps --format json 2>$null
    $runningCount = 0
    foreach ($l in $psLines) {
        if (-not $l.Trim()) { continue }
        try {
            $o = $l | ConvertFrom-Json
            if ($o.State -eq "running") { $runningCount += 1 }
            if ($o.Health -and $o.Health -ne "healthy") { $unhealthy += "$($o.Service):$($o.Health)" }
        } catch {}
    }
    Report-Check "Services healthy" ($runningCount -gt 0 -and $unhealthy.Count -eq 0) ("$runningCount actif(s), non-healthy: $($unhealthy -join ',')") "Exécutez .\scripts\start.ps1."
} else {
    Report-Check "Services healthy" $false "Docker arrêté" "Démarrez Docker Desktop."
}

# 9. Clés présentes dans .env (noms seulement, jamais les valeurs)
$envKeysOk = $false
$missingKeys = @()
$requiredKeys = @(
    "ENVIRONMENT", "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD",
    "API_PG_USER", "API_PG_PASSWORD", "AUTH_PG_USER", "AUTH_PG_PASSWORD",
    "SCORING_PG_USER", "SCORING_PG_PASSWORD", "BATCH_PG_USER", "BATCH_PG_PASSWORD",
    "GRAFANA_PG_USER", "GRAFANA_PG_PASSWORD", "JWT_SECRET", "JWT_EXPIRE_MINUTES",
    "HMAC_SECRET_KEY", "ERASURE_HMAC_KEY", "FRAUDLENS_API_URL", "FRAUDLENS_AUTH_URL"
)
if ((Test-Path ".env") -and (Test-Path ".env.example")) {
    $curKeys = Get-Content ".env" | Where-Object { $_ -match "^\s*([A-Z0-9_]+)=" } | ForEach-Object { $Matches[1] }
    $missingKeys = $requiredKeys | Where-Object { $_ -notin $curKeys }
    $envKeysOk = ($missingKeys.Count -eq 0)
    $envDetail = if ($envKeysOk) { "$($curKeys.Count) clés présentes (dont $($requiredKeys.Count) requises OK)" } else { "Clés requises manquantes : $($missingKeys -join ', ')" }
} else {
    $envDetail = ".env ou .env.example manquant"
}
Report-Check "Clés .env (noms seuls)" $envKeysOk $envDetail "Complétez .env à partir de .env.example."

# 10. Migrations PostgreSQL, alias production, tables Delta (via Python .venv)
if (Test-Path $venvPy) {
    $pyDiag = @'
import os, sys, json
sys.path.insert(0, os.getcwd())
from dotenv import load_dotenv
load_dotenv()
res = {"pg_mig": None, "pg_err": None, "mlflow_prod": None, "delta": {}}
try:
    from src.common.db import get_connection
    with get_connection(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT version FROM schema_migrations ORDER BY version DESC LIMIT 1")
            row = cur.fetchone()
            res["pg_mig"] = row["version"] if isinstance(row, dict) else (row[0] if row else None)
except Exception as e:
    res["pg_err"] = type(e).__name__
try:
    from mlflow.tracking import MlflowClient
    c = MlflowClient(tracking_uri=os.getenv("MLFLOW_TRACKING_URI", "sqlite:///mlflow.db"))
    mv = c.get_model_version_by_alias(os.getenv("MLFLOW_MODEL_NAME", "fraudlens-detector"), os.getenv("DEFAULT_MODEL_ALIAS", "production"))
    res["mlflow_prod"] = f"v{mv.version}"
except Exception as e:
    res["mlflow_prod"] = None
for name, p in [
    ("bronze", os.getenv("BRONZE_DELTA_PATH", "lakehouse/bronze/transactions")),
    ("silver", os.getenv("SILVER_DELTA_PATH", "lakehouse/silver/transactions")),
    ("gold_features", os.getenv("GOLD_DELTA_PATH", "lakehouse/gold/features")),
    ("gold_scores", os.getenv("SCORES_DELTA_PATH", "lakehouse/gold/scores")),
]:
    res["delta"][name] = os.path.exists(os.path.join(p, "_delta_log"))
print(json.dumps(res))
'@
    $tmpPy = [System.IO.Path]::ChangeExtension([System.IO.Path]::GetTempFileName(), ".py")
    Set-Content -Path $tmpPy -Value $pyDiag -Encoding UTF8
    $diagJson = (& $venvPy $tmpPy 2>$null | Select-Object -Last 1)
    Remove-Item -Path $tmpPy -Force -ErrorAction SilentlyContinue
    try {
        $d = $diagJson | ConvertFrom-Json
        $migOk = -not [string]::IsNullOrWhiteSpace([string]$d.pg_mig)
        Report-Check "Migrations PostgreSQL" $migOk ($(if ($migOk) { "Dernière : $($d.pg_mig)" } else { "Erreur : $($d.pg_err)" })) "Exécutez .venv\Scripts\python.exe -m scripts.migrate_db."

        $prodOk = -not [string]::IsNullOrWhiteSpace([string]$d.mlflow_prod)
        Report-Check "Alias MLflow @production" $prodOk ($(if ($prodOk) { $d.mlflow_prod } else { "Absent" })) "Exécutez .venv\Scripts\python.exe -m src.models.select_production."

        $badDelta = @()
        foreach ($prop in $d.delta.PSObject.Properties) {
            if (-not $prop.Value) { $badDelta += $prop.Name }
        }
        Report-Check "Tables Delta lisibles" ($badDelta.Count -eq 0) ($(if ($badDelta.Count -eq 0) { "bronze, silver, gold_features, gold_scores OK" } else { "Manquantes : $($badDelta -join ', ')" })) "Vérifiez lakehouse/ et relancez le pipeline."
    } catch {
        Report-Check "Diagnostic Python" $false "Sortie invalide" "Vérifiez .venv et .env."
    }
}

# 11. Topics Kafka
if ($dockerOk) {
    $topicsOut = docker exec fraudlens-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>$null
    $kOk = ($LASTEXITCODE -eq 0) -and ($topicsOut -match "transactions_live")
    Report-Check "Topics Kafka" $kOk ($(if ($kOk) { ($topicsOut -join ", ") } else { "Topic transactions_live absent ou Kafka arrêté" })) "Démarrez Kafka et créez le topic transactions_live."
}

Write-Host ""
if ($failures -eq 0) {
    Write-Host "[OK GLOBAL] Tous les contrôles doctor ont réussi." -ForegroundColor Green
    exit 0
} else {
    Write-Host ("[ECHEC GLOBAL] {0} contrôle(s) en échec." -f $failures) -ForegroundColor Red
    exit 1
}
