$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

Write-Host "=== FraudLens : Sauvegarde locale (hors secrets et comptes démo) ===" -ForegroundColor Cyan

# 1. Contrôle d'espace libre sur C:
$freeGb = [math]::Round(((Get-PSDrive C).Free / 1GB), 2)
Write-Host ("[1/4] Espace libre sur C: : {0} Go" -f $freeGb)
if ($freeGb -lt 8.0) {
    Write-Error ("Espace insuffisant sur C: ({0} Go < 8 Go). Sauvegarde annulée." -f $freeGb)
    exit 1
}

# 2. Lecture de POSTGRES_USER et POSTGRES_DB depuis .env (sans jamais les afficher en clair pour les secrets)
$pgUser = "fraudlens"
$pgDb = "fraudlens"
if (Test-Path ".env") {
    foreach ($line in Get-Content ".env") {
        if ($line -match "^\s*POSTGRES_USER=(.+)$") { $pgUser = $Matches[1].Trim() }
        if ($line -match "^\s*POSTGRES_DB=(.+)$") { $pgDb = $Matches[1].Trim() }
    }
}

$ts = Get-Date -Format "yyyyMMdd_HHmmss"
$destDir = Join-Path $ProjectRoot (Join-Path "backup" $ts)
New-Item -ItemType Directory -Path $destDir -Force | Out-Null

# 3. pg_dump PostgreSQL
$dumpPath = Join-Path $destDir "$pgDb.sql"
Write-Host "[2/4] Sauvegarde PostgreSQL (pg_dump)..."
docker exec fraudlens-postgres pg_dump -U $pgUser -d $pgDb --no-owner --no-privileges > $dumpPath
if ($LASTEXITCODE -ne 0) {
    Write-Error "Échec de pg_dump sur fraudlens-postgres."
    exit 1
}

# 4. Copie de mlflow.db (le fichier .demo_credentials.local et .env sont explicitement exclus)
Write-Host "[3/4] Copie de mlflow.db (exclusion explicite de .demo_credentials.local et .env)..."
if (Test-Path "mlflow.db") {
    Copy-Item -Path "mlflow.db" -Destination (Join-Path $destDir "mlflow.db") -Force
}

Write-Host "[4/4] Résumé de la sauvegarde ($destDir) :"
Get-ChildItem -Path $destDir | Select-Object Name, @{Name="Taille_Ko";Expression={[math]::Round($_.Length / 1KB, 2)}} | Format-Table -AutoSize
Write-Host "Sauvegarde terminée (.demo_credentials.local exclu)." -ForegroundColor Green
exit 0
