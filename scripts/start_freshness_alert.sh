#!/usr/bin/env bash
# Start Mailpit and the freshness monitor in its OWN container, outside the compose
# "spark" service: a plain `docker run` of the same image. So `docker compose kill/
# restart/stop spark` (a Drill 1 variant) can't take the alert down with the job;
# rehearsal 2026-12-18 showed a `docker compose run` monitor dies with the service.
#   scripts/start_freshness_alert.sh [extra freshness_alert.py args]
# Log: docker logs -f kloudkart_freshness ; inbox: http://localhost:8025
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
docker compose --profile alerts up -d mailpit
docker rm -f kloudkart_freshness >/dev/null 2>&1 || true

envval() {   # read KEY from .env without printing it; strip optional quotes
  grep -E "^$1=" .env 2>/dev/null | tail -1 | cut -d= -f2- | sed -e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'$/\1/"
}
PGPASSWORD="$(envval PGPASSWORD)"; export PGPASSWORD   # passed to docker by NAME below, never on the command line
PGUSER="$(envval PGUSER)"; export PGUSER="${PGUSER:-kloudkart}"
PGDATABASE="$(envval PGDATABASE)"; export PGDATABASE="${PGDATABASE:-kloudkart}"
[ -n "$PGPASSWORD" ] || { echo "PGPASSWORD missing from .env"; exit 1; }

PROJECT=$(docker inspect kloudkart_analytics --format '{{index .Config.Labels "com.docker.compose.project"}}')
IMAGE=$(docker inspect "${PROJECT}-spark-1" --format '{{.Config.Image}}')
LD="$(envval LANDING_DIR)"; LD="${LD:-./landing}"
case "$LD" in
  .*|/*|?:*) LANDING_SRC="$(cd "$LD" && (pwd -W 2>/dev/null || pwd))" ;;   # a folder on this machine
  *)         LANDING_SRC="${PROJECT}_${LD}" ;;                           # a named Docker volume
esac
JOBS_SRC="$(cd jobs && (pwd -W 2>/dev/null || pwd))"

# labels: override the compose labels the image carries, so no compose command ever selects this container
docker run -d --name kloudkart_freshness --restart unless-stopped \
  --network "${PROJECT}_default" \
  --label com.docker.compose.project=kloudkart-monitor --label com.docker.compose.service=freshness-monitor \
  -e PGHOST=db -e PGPORT=5432 -e PGDATABASE -e PGUSER -e PGPASSWORD \
  -e LANDING_DIR=/opt/kloudkart/landing \
  -v "$LANDING_SRC:/opt/kloudkart/landing:ro" -v "$JOBS_SRC:/opt/kloudkart/jobs:ro" \
  "$IMAGE" python3 -u /opt/kloudkart/jobs/alerts/freshness_alert.py "$@" >/dev/null
echo "monitor started (independent of the spark service): docker logs -f kloudkart_freshness ; inbox: http://localhost:8025"
