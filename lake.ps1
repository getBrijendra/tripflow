<#
Helper for the local stack on Windows.

  .\lake.ps1 up                       build images and start the stack
  .\lake.ps1 download [-- args]       download TLC data (default 2024-01..2024-03)
  .\lake.ps1 pipeline [-- args]       run bronze -> silver for everything landed
  .\lake.ps1 job <layer/job> [args]   run one job, e.g. job bronze/ingest_trips --service yellow
  .\lake.ps1 test                     run the unit tests in the Spark container
  .\lake.ps1 sql                      open a spark-sql shell (Delta enabled)
  .\lake.ps1 shell                    bash inside spark-master
  .\lake.ps1 logs [service]           follow logs
  .\lake.ps1 down                     stop the stack (data volumes are kept)
#>
param(
    [Parameter(Position = 0)][string]$Command = "help",
    [Parameter(Position = 1, ValueFromRemainingArguments = $true)][string[]]$Rest = @()
)

$ErrorActionPreference = "Stop"
$ComposeFile = Join-Path $PSScriptRoot "local/docker-compose.yml"

function Invoke-Compose { docker compose -f $ComposeFile @args; if ($LASTEXITCODE) { exit $LASTEXITCODE } }

switch ($Command) {
    "up" {
        Invoke-Compose up -d --build
        Write-Host "Spark master  http://localhost:8080"
        Write-Host "Spark history http://localhost:18080"
        Write-Host "SeaweedFS     http://localhost:8888 (filer)"
    }
    "down"     { Invoke-Compose down }
    "download" { python (Join-Path $PSScriptRoot "scripts/download_tlc.py") @Rest; exit $LASTEXITCODE }
    "pipeline" { Invoke-Compose exec spark-master bash /opt/project/scripts/run_pipeline.sh @Rest }
    "job" {
        if ($Rest.Count -lt 1) { throw "usage: .\lake.ps1 job <layer/job> [args]" }
        Invoke-Compose exec spark-master bash /opt/project/scripts/submit.sh @Rest
    }
    "test"  { Invoke-Compose exec spark-master python3 -m pytest /opt/project/tests @Rest }
    "sql"   { Invoke-Compose exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 }
    "shell" { Invoke-Compose exec spark-master bash }
    "logs"  { Invoke-Compose logs -f @Rest }
    default { Get-Content $PSCommandPath -TotalCount 13 | Select-Object -Skip 1 | ForEach-Object { Write-Host $_ } }
}
