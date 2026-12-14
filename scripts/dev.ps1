<#
.SYNOPSIS
    Script d'exploitation Docker Compose (micro-services par profil), API FastAPI et UI Streamlit.
.EXAMPLE
    .\scripts\dev.ps1 up base
    .\scripts\dev.ps1 up app
    .\scripts\dev.ps1 up streaming
    .\scripts\dev.ps1 up airflow
    .\scripts\dev.ps1 up all
    .\scripts\dev.ps1 ps
    .\scripts\dev.ps1 logs api
    .\scripts\dev.ps1 api
    .\scripts\dev.ps1 ui
    .\scripts\dev.ps1 down
#>

param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet("up", "down", "logs", "ps", "auth", "api", "ui")]
    [string]$Command,

    [Parameter(Position = 1)]
    [string]$Target = "base"
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$VenvPython = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
$PythonBin = if (Test-Path $VenvPython) { $VenvPython } else { "python" }
$AllowedProfiles = @("base", "airflow", "cdc", "bi", "app", "streaming", "all")

Push-Location $ProjectRoot
try {
    switch ($Command) {
        "up" {
            if ($AllowedProfiles -notcontains $Target) {
                throw "Profil invalide '$Target'. Valeurs autorisées : $($AllowedProfiles -join ', ')"
            }
            if ($Target -eq "airflow" -or $Target -eq "app" -or $Target -eq "streaming" -or $Target -eq "all") {
                docker compose build airflow-init
            }
            if ($Target -eq "app" -or $Target -eq "streaming" -or $Target -eq "all") {
                docker compose build api
            }
            if ($Target -eq "app" -or $Target -eq "all") {
                docker compose build ui
            }
            docker compose --profile $Target up -d
        }
        "down" {
            docker compose --profile base --profile airflow --profile cdc --profile bi --profile app --profile streaming --profile all down
        }
        "ps" {
            docker compose ps
        }
        "logs" {
            if ([string]::IsNullOrWhiteSpace($Target) -or $Target -eq "base") {
                docker compose logs -f
            } else {
                docker compose logs -f $Target
            }
        }
        "auth" {
            & $PythonBin -m uvicorn src.auth.app:get_auth_app --factory --host 127.0.0.1 --port 8001
        }
        "api" {
            & $PythonBin -m uvicorn src.api.app:get_app --factory --host 127.0.0.1 --port 8000
        }
        "ui" {
            & $PythonBin -m streamlit run src/ui/app.py --server.port 8501
        }
    }
}
finally {
    Pop-Location
}
