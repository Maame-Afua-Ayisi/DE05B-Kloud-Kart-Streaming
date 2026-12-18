#!/usr/bin/env bash
# Start the streaming job detached inside the spark container.
#   scripts/start_spark_ingester.sh [version] [extra spark_ingester.py args...]
# Log: ./checkpoints/logs/stream_<version>.log (outside the checkpoint itself)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1   # Git Bash on Windows: do not rewrite /opt/... paths
V="${1:-v1}"; shift || true
docker compose exec -T spark mkdir -p /opt/kloudkart/checkpoints/logs
if docker compose exec -T spark pgrep -f "spark_ingester.py --version $V( |$)" >/dev/null; then
  echo "stream_$V is already running"; exit 1
fi
ARGS=""; [ $# -gt 0 ] && ARGS=$(printf ' %q' "$@")     # keep each argument whole (e.g. "scoreboard_5min:5 minutes:")
LOG=checkpoints/logs/stream_$V.log
BEFORE=$( { wc -l < "$LOG"; } 2>/dev/null || echo 0)          # only lines written after this launch count
docker compose exec -d spark bash -c "spark-submit --driver-memory \$SPARK_DRIVER_MEMORY /opt/kloudkart/jobs/ingest/spark_ingester.py --version $V$ARGS >> /opt/kloudkart/checkpoints/logs/stream_$V.log 2>&1"
# Confirm it came up (post-mortem action 4): wait for this launch's query_started,
# or fail loudly if the process is gone. A detached launch says nothing by itself.
for i in $(seq 1 90); do
  sleep 2
  if tail -n +$((BEFORE + 1)) "$LOG" 2>/dev/null | grep -q '"query_started"'; then
    echo "started stream_$V; log: $LOG"; exit 0
  fi
  if [ "$i" -ge 5 ] && ! docker compose exec -T spark pgrep -f "spark_ingester.py --version $V( |$)" >/dev/null; then
    echo "FAILED: stream_$V exited during start-up. Last log lines:"; tail -n +$((BEFORE + 1)) "$LOG" | tail -8; exit 1
  fi
done
echo "WARNING: stream_$V still running but not confirmed started after 180 s; check $LOG"; exit 1
