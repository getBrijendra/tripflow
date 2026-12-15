<#
TripFlow on the local Docker stack.

  Platform
    .\tripflow.ps1 up                   build images and start Spark + object storage
    .\tripflow.ps1 down                 stop the stack (data volumes are kept)
    .\tripflow.ps1 status               show running services
    .\tripflow.ps1 logs [service]       follow logs
    .\tripflow.ps1 test [pytest args]   run the test suite in the Spark container
    .\tripflow.ps1 sql                  spark-sql shell with Delta enabled
    .\tripflow.ps1 shell                bash in the spark-master container

  Pipeline (any tripflow command)
    .\tripflow.ps1 datasets
    .\tripflow.ps1 run -d nyc_tlc --from 2024-01 --to 2024-03
    .\tripflow.ps1 stream -d nyc_tlc
    .\tripflow.ps1 replay -d nyc_tlc --day 2024-01-17 --speed 120
#>
$ErrorActionPreference = "Stop"
$ComposeFile = Join-Path $PSScriptRoot "local/docker-compose.yml"
$Command = if ($args.Count -gt 0) { $args[0] } else { "help" }
$Rest = if ($args.Count -gt 1) { $args[1..($args.Count - 1)] } else { @() }

function Invoke-Compose {
    docker compose -f $ComposeFile @args
    if ($LASTEXITCODE) { exit $LASTEXITCODE }
}

switch ($Command) {
    "up" {
        Invoke-Compose up -d --build
        Write-Host ""
        Write-Host "Spark master   http://localhost:8080"
        Write-Host "Spark history  http://localhost:18080"
        Write-Host "Storage filer  http://localhost:8888"
        Write-Host "MLflow         http://localhost:5000"
    }
    "down"   { Invoke-Compose down }
    "status" { Invoke-Compose ps }
    "logs"   { Invoke-Compose logs -f @Rest }
    "test"   { Invoke-Compose exec spark-master python3 -m pytest @Rest }
    "sql"    { Invoke-Compose exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 }
    "shell"  { Invoke-Compose exec spark-master bash }
    { $_ -in "help", "-h", "--help" } {
        Get-Content $PSCommandPath -TotalCount 17 | Select-Object -Skip 1 | ForEach-Object { Write-Host $_ }
    }
    default  { Invoke-Compose exec spark-master tripflow-submit @args }
}
