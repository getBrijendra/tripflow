#!/usr/bin/env bash
# TripFlow on the local Docker stack (macOS / Linux / Git Bash). Same commands as tripflow.ps1:
#   ./tripflow.sh up | down | status | logs | test | sql | shell
#   ./tripflow.sh run -d nyc_tlc --from 2024-01 --to 2024-03
set -euo pipefail

compose=(docker compose -f "$(cd "$(dirname "$0")" && pwd)/local/docker-compose.yml")

case "${1:-help}" in
  up)
    "${compose[@]}" up -d --build
    printf '\nSpark master   http://localhost:8080\nSpark history  http://localhost:18080\nStorage filer  http://localhost:8888\nMLflow         http://localhost:5000\n' ;;
  down)   "${compose[@]}" down ;;
  status) "${compose[@]}" ps ;;
  logs)   shift; "${compose[@]}" logs -f "$@" ;;
  test)   shift; "${compose[@]}" exec spark-master python3 -m pytest "$@" ;;
  sql)    "${compose[@]}" exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 ;;
  shell)  "${compose[@]}" exec spark-master bash ;;
  help|-h|--help) sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//' ;;
  *)      "${compose[@]}" exec spark-master tripflow-submit "$@" ;;
esac
