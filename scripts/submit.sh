#!/usr/bin/env bash
# Submit a job to the local Spark cluster. Runs inside the spark-master container.
#   submit.sh bronze/ingest_trips --service yellow
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: submit.sh <layer/job> [job args...]" >&2
  exit 1
fi

job="$1"; shift

exec /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --driver-memory "${DRIVER_MEMORY:-1g}" \
  --executor-memory "${EXECUTOR_MEMORY:-2g}" \
  --conf spark.sql.shuffle.partitions="${SHUFFLE_PARTITIONS:-16}" \
  "/opt/project/jobs/${job}.py" "$@"
