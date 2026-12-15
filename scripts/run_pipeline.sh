#!/usr/bin/env bash
# Run bronze -> silver end to end for everything in the landing zone.
# Runs inside the spark-master container. Airflow replaces this in a later phase.
set -euo pipefail

submit=/opt/project/scripts/submit.sh

bash "$submit" bronze/ingest_zones
bash "$submit" silver/build_zones
bash "$submit" bronze/ingest_trips --service yellow
bash "$submit" bronze/ingest_trips --service green
bash "$submit" silver/build_trips "$@"
