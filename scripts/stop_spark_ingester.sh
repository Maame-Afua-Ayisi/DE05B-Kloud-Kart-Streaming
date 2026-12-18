#!/usr/bin/env bash
# Stop the streaming job. Default: graceful (SIGTERM, Spark stops the query and
# the current batch either commits or rolls back). --kill: SIGKILL, for drills.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
SIG=TERM; [ "${1:-}" = "--kill" ] && SIG=KILL
PIDS=$(docker compose exec -T spark pgrep -f "org.apache.spark.deploy.SparkSubmit.*spark_ingester.py" || true)
if [ -z "$PIDS" ]; then echo "no stream job running"; exit 0; fi
echo "sending SIG$SIG to $PIDS"
docker compose exec -T spark kill -s $SIG $PIDS
for i in $(seq 1 30); do
  docker compose exec -T spark pgrep -f "spark_ingester.py" >/dev/null || { echo "stopped"; exit 0; }
  sleep 1
done
echo "still running after 30s"; exit 1
