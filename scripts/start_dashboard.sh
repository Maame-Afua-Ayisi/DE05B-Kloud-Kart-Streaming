#!/usr/bin/env bash
# Start the read-only scoreboard dashboard in its OWN container (same image, same
# pattern as start_freshness_alert.sh), published on 127.0.0.1 only: reachable from
# this machine, not from the network.
#   scripts/start_dashboard.sh            -> http://localhost:${DASHBOARD_PORT:-8050}
# Stop: docker rm -f kloudkart_dashboard   (or python run_all.py down)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
docker rm -f kloudkart_dashboard >/dev/null 2>&1 || true

# shellcheck source=env_lib.sh
source scripts/env_lib.sh
load_pg_env
PORT="$(envval DASHBOARD_PORT)"; PORT="${PORT:-8050}"

PROJECT=$(docker inspect kloudkart_analytics --format '{{index .Config.Labels "com.docker.compose.project"}}')
IMAGE=$(docker inspect "${PROJECT}-spark-1" --format '{{.Config.Image}}')
LD="$(envval LANDING_DIR)"; LD="${LD:-./landing}"
case "$LD" in
  .*|/*|?:*) LANDING_SRC="$(cd "$LD" && (pwd -W 2>/dev/null || pwd))" ;;   # a folder on this machine
  *)         LANDING_SRC="${PROJECT}_${LD}" ;;                           # a named Docker volume
esac
JOBS_SRC="$(cd jobs && (pwd -W 2>/dev/null || pwd))"

docker run -d --name kloudkart_dashboard --restart unless-stopped \
  --network "${PROJECT}_default" -p "127.0.0.1:${PORT}:8050" \
  --label com.docker.compose.project=kloudkart-dashboard --label com.docker.compose.service=dashboard \
  -e PGHOST=db -e PGPORT=5432 -e PGDATABASE -e PGUSER -e PGPASSWORD \
  -e LANDING_DIR=/opt/kloudkart/landing -e MAILPIT_API=http://mailpit:8025 \
  -v "$LANDING_SRC:/opt/kloudkart/landing:ro" -v "$JOBS_SRC:/opt/kloudkart/jobs:ro" \
  "$IMAGE" python3 -u /opt/kloudkart/jobs/dashboard/scoreboard_dashboard.py >/dev/null
echo "dashboard started: http://localhost:${PORT}  (read-only; log: docker logs kloudkart_dashboard)"
