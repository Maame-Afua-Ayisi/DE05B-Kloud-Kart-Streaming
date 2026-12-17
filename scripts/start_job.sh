#!/usr/bin/env bash
# Start the streaming job detached inside the spark container.
#   scripts/start_job.sh [version] [extra stream_job.py args...]
# Log: ./checkpoints/logs/stream_<version>.log (outside the checkpoint itself)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1   # Git Bash on Windows: do not rewrite /opt/... paths
V="${1:-v1}"; shift || true
docker compose exec -T spark mkdir -p /opt/kloudkart/checkpoints/logs
if docker compose exec -T spark pgrep -f "stream_job.py --version $V( |$)" >/dev/null; then
  echo "stream_$V is already running"; exit 1
fi
ARGS=""; [ $# -gt 0 ] && ARGS=$(printf ' %q' "$@")     # keep each argument whole (e.g. "scoreboard_5min:5 minutes:")
docker compose exec -d spark bash -c "spark-submit --driver-memory \$SPARK_DRIVER_MEMORY /opt/kloudkart/jobs/stream_job.py --version $V$ARGS >> /opt/kloudkart/checkpoints/logs/stream_$V.log 2>&1"
echo "started stream_$V; log: checkpoints/logs/stream_$V.log"
