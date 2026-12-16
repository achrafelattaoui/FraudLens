$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

Write-Host "=== FraudLens : Arrêt propre des services (sans supprimer les volumes) ===" -ForegroundColor Cyan
docker compose --profile all stop
if ($LASTEXITCODE -ne 0) {
    Write-Error "Erreur lors de l'arrêt des conteneurs."
    exit 1
}
Write-Host "Tous les services ont été arrêtés proprement. Les volumes et données sont conservés." -ForegroundColor Green
exit 0
