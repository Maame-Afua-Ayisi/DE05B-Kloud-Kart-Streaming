#!/usr/bin/env bash
# All drill rehearsals on one live feed, from a clean state:
#   Drill 1 twice (kill during the PostgreSQL write; kill between offset and commit),
#   then Drill 2 (1-minute -> 5-minute windows, v1 -> v2), then a final reconcile.
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
EV=evidence/rehearsals_$(date -u +%Y%m%dT%H%M%SZ); mkdir -p "$EV"
step() { echo "$(date -u +%FT%TZ) $*" | tee -a "$EV/run.log"; }
bash scripts/reset_test_env.sh --yes stream_v1 stream_v2 >/dev/null
rm -rf checkpoints/archive
: > checkpoints/logs/stream_v1.log; : > checkpoints/logs/stream_v2.log
docker compose exec -T db sh -c 'psql -q -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "DROP TABLE IF EXISTS scoreboard_5min"'
bash scripts/start_spark_ingester.sh v1 >/dev/null
for i in $(seq 1 60); do grep -q query_started checkpoints/logs/stream_v1.log && break; sleep 2; done
step "job v1 up; generator 9 min"
python -u event_generator.py --cohort cohort_1 --out landing --minutes 9 > "$EV/generator.log" 2>&1 &
GEN=$!
sleep 60
step "Drill 1 rehearsal #1 (kill during the PostgreSQL transaction)"
bash scripts/drill1_kill_spark_job.sh db v1 2>&1 | tee -a "$EV/run.log"
sleep 30
step "Drill 1 rehearsal #2 (kill between offsets/N and commits/N)"
bash scripts/drill1_kill_spark_job.sh spark v1 2>&1 | tee -a "$EV/run.log"
sleep 30
step "Drill 2 rehearsal: 1-minute -> 5-minute windows"
bash scripts/drill2_ship_scoreboard_change.sh v1 v2 "scoreboard_5min:5 minutes:" yes 2>&1 | tee -a "$EV/run.log"
wait $GEN
step "generator done; final reconcile of both versions after drain"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query stream_v1,stream_v2 \
  --scoreboards "v1,scoreboard_5min:5 minutes:" --wait-idle 120 2>&1 | tee "$EV/final_reconcile.txt" | tail -4 | tee -a "$EV/run.log"
bash scripts/stop_spark_ingester.sh >/dev/null
step "rehearsals end"
