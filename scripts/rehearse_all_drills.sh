#!/usr/bin/env bash
# Every drill rehearsal, each from a clean test state on a live feed (about 30 min):
#   A. scripts/rehearse_drills_quick.sh: Drill 1 (mid-PostgreSQL-write, mid-Spark-batch) + Drill 2 (1-minute -> 5-minute windows)
#   B. Drill 2 with a different kind of change: add a per-city breakdown (scoreboard_minute_city:1 minute:city)
#   C. Drill 1 variant: the whole spark container is killed, not just the job
# Rehearsal tables and their sql/ files are removed at the end (sql files kept in evidence/).
# TEST USE ONLY: resets the pipeline tables and landing folder.
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
EV=evidence/rehearsals_all_$(date -u +%Y%m%dT%H%M%SZ); mkdir -p "$EV" evidence/rehearsal_sql_artifacts
step() { echo "$(date -u +%FT%TZ) $*" | tee -a "$EV/run.log"; }
psqlq() { docker compose exec -T db sh -c "psql -q -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c \"$1\"" | tr -d '\r'; }
park_sql() { for f in sql/[0-9][0-9][0-9]_scoreboard_*.sql; do [ -e "$f" ] && mv "$f" "evidence/rehearsal_sql_artifacts/$(basename "$f" .sql)_$(date -u +%H%M%S).sql"; done; }
clean() {
  bash scripts/reset_test_env.sh --yes stream_v1 stream_v2 >/dev/null
  rm -rf checkpoints/archive; : > checkpoints/logs/stream_v1.log; : > checkpoints/logs/stream_v2.log
  psqlq "DROP TABLE IF EXISTS scoreboard_5min; DROP TABLE IF EXISTS scoreboard_minute_city"
  park_sql
}

step "A. Drill 1 x2 + Drill 2 (window change)"
clean
bash scripts/rehearse_drills_quick.sh 2>&1 | tee "$EV/A_rehearsals.log" | grep -E "RESULT|FAILED|IN FLIGHT|KILL|rehearsals end" | tee -a "$EV/run.log"
park_sql

step "B. Drill 2: add a per-city breakdown"
clean
bash scripts/start_spark_ingester.sh v1 | tee -a "$EV/run.log"
python -u event_generator.py --cohort cohort_1 --out landing --minutes 6 > "$EV/B_generator.log" 2>&1 &
GEN=$!
sleep 90
bash scripts/drill2_ship_scoreboard_change.sh v1 v2 "scoreboard_minute_city:1 minute:city" yes 2>&1 | tee "$EV/B_drill2.log" | grep -E "^20|RESULT" | tee -a "$EV/run.log"
wait $GEN
step "B. feed done; final reconcile of both versions"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query stream_v1,stream_v2 \
  --scoreboards "v1,scoreboard_minute_city:1 minute:city" --wait-idle 120 > "$EV/B_final_reconcile.txt" 2>&1
tail -1 "$EV/B_final_reconcile.txt" | tee -a "$EV/run.log"
bash scripts/stop_spark_ingester.sh >/dev/null
park_sql

step "C. Drill 1: kill the whole spark container"
clean
bash scripts/start_spark_ingester.sh v1 | tee -a "$EV/run.log"
python -u event_generator.py --cohort cohort_1 --out landing --minutes 4 > "$EV/C_generator.log" 2>&1 &
GEN=$!
sleep 75
bash scripts/drill1_kill_spark_container.sh v1 2>&1 | tee "$EV/C_drill1_container.log" | tee -a "$EV/run.log"
wait $GEN
step "C. feed done; final reconcile"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query stream_v1 --wait-idle 120 > "$EV/C_final_reconcile.txt" 2>&1
tail -1 "$EV/C_final_reconcile.txt" | tee -a "$EV/run.log"
bash scripts/stop_spark_ingester.sh >/dev/null

psqlq "DROP TABLE IF EXISTS scoreboard_5min; DROP TABLE IF EXISTS scoreboard_minute_city"
park_sql
step "all rehearsals end"
