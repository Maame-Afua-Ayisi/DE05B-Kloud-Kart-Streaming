#!/usr/bin/env bash
# Start the plain Python ingester (ADR-004) detached inside the spark container.
#   scripts/start_simple.sh [extra simple_ingester.py args...]
# Log: ./checkpoints/logs/simple_v1.log. Stop: docker compose exec spark pkill -f simple_ingester.py
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
docker compose exec -T spark mkdir -p /opt/kloudkart/checkpoints/logs
if docker compose exec -T spark pgrep -f "simple_ingester.py" >/dev/null; then
  echo "simple_v1 is already running"; exit 1
fi
ARGS=""; [ $# -gt 0 ] && ARGS=$(printf ' %q' "$@")
LOG=checkpoints/logs/simple_v1.log
BEFORE=$( { wc -l < "$LOG"; } 2>/dev/null || echo 0)
docker compose exec -d spark bash -c "python3 -u /opt/kloudkart/jobs/ingest/simple_ingester.py$ARGS >> /opt/kloudkart/checkpoints/logs/simple_v1.log 2>&1"
for i in $(seq 1 15); do
  sleep 1
  if tail -n +$((BEFORE + 1)) "$LOG" 2>/dev/null | grep -q '"simple_ingester_started"'; then
    echo "started simple_v1; log: $LOG"; exit 0
  fi
done
echo "FAILED: simple_v1 did not start. Last log lines:"; tail -n +$((BEFORE + 1)) "$LOG" | tail -8; exit 1
