#!/usr/bin/env bash
# Start Mailpit and the freshness monitor in its own container (independent of
# the spark container and of the job). Log: docker logs -f kloudkart_freshness
#   scripts/start_monitor.sh [extra freshness_monitor.py args]
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
docker compose --profile alerts up -d mailpit
docker rm -f kloudkart_freshness >/dev/null 2>&1 || true
docker compose run -d --no-deps --name kloudkart_freshness spark \
  python3 -u /opt/kloudkart/jobs/alerts/freshness_monitor.py "$@"
echo "monitor started: docker logs -f kloudkart_freshness ; inbox: http://localhost:8025"
