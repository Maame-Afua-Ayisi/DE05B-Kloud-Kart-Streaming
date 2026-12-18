#!/usr/bin/env bash
# Re-test of the plain Python ingester after archiving was added (ADR-004 follow-up).
# From a clean state: start the ingester, 10-minute normal feed, landing/archive
# file counts every 10 s, a Drill 1 kill -9 mid-write at ~4 min, then the start-up
# sweep (a committed file put back in landing must be archived, not re-counted),
# reconcile and per-file latency.  TEST USE ONLY: it resets the test tables.
#   scripts/test_python_archiving.sh [minutes]      (default 10)
# Evidence: evidence/python_archiving_<ts>/
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
MIN=${1:-10}; Q=simple_v1
TS=$(date -u +%Y%m%dT%H%M%SZ); EV=evidence/python_archiving_$TS; mkdir -p "$EV"
step() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$EV/timeline.log"; }
counts() { docker compose exec -T spark sh -c 'echo "$(find /opt/kloudkart/landing -maxdepth 1 -name "events_*.csv" | wc -l),$(find /opt/kloudkart/landing/_archive /opt/kloudkart/checkpoints/landing_archive -name "events_*.csv" 2>/dev/null | wc -l)"' | tr -d '\r'; }

step "reset (test data only)"
bash scripts/stop_python_ingester.sh >/dev/null 2>&1 || true
bash scripts/reset_test_env.sh --yes | tail -1 | tee -a "$EV/timeline.log"
: > checkpoints/logs/$Q.log
bash scripts/start_python_ingester.sh | tee -a "$EV/timeline.log"

echo "utc,landing_files,archived_files" > "$EV/landing_counts.csv"
( end=$(( $(date +%s) + MIN * 60 + 150 )); while [ "$(date +%s)" -lt "$end" ]; do
    echo "$(date -u +%T),$(counts)" >> "$EV/landing_counts.csv"; sleep 10; done ) &
SAMPLER=$!

step "generator start: --cohort cohort_1 --minutes $MIN"
python -u event_generator.py --cohort cohort_1 --out landing --minutes "$MIN" > "$EV/generator.log" 2>&1 &
GEN=$!

sleep 240
step "Drill 1 kill -9 mid-write (scripts/drill1_kill_python_ingester.sh)"
bash scripts/drill1_kill_python_ingester.sh > "$EV/drill1.txt" 2>&1
step "drill1 result: $(tail -2 "$EV/drill1.txt" | head -1)"

wait $GEN; step "generator end"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query $Q --wait-idle 120 > "$EV/reconcile_after_run.txt" 2>&1
step "reconcile after run: $(tail -1 "$EV/reconcile_after_run.txt")"
step "counts after run (landing,archived): $(counts)"

step "sweep test: put one already-committed file back into landing, restart"
F=$(docker compose exec -T spark sh -c 'find /opt/kloudkart/landing/_archive -name "events_*.csv" | sort | head -1' | tr -d '\r')
docker compose exec -T spark cp -p "$F" /opt/kloudkart/landing/
step "copied back: $(basename "$F"); counts now: $(counts)"
ROWS_BEFORE=$(docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "select count(*) from raw_events"' | tr -d '\r')
bash scripts/stop_python_ingester.sh >/dev/null 2>&1; sleep 2
bash scripts/start_python_ingester.sh | tee -a "$EV/timeline.log"
sleep 12
grep '"simple_ingester_started"' checkpoints/logs/$Q.log | tail -1 | tee -a "$EV/timeline.log"
ROWS_AFTER=$(docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "select count(*) from raw_events"' | tr -d '\r')
step "sweep: raw_events before=$ROWS_BEFORE after=$ROWS_AFTER; counts now: $(counts)"

docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query $Q --wait-idle 60 > "$EV/reconcile.txt" 2>&1
step "final reconcile: $(tail -1 "$EV/reconcile.txt")"
kill $SAMPLER 2>/dev/null; wait $SAMPLER 2>/dev/null
docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\copy (SELECT source_file, batch_id, landed_at, committed_at, latency_s, data_rows, inserted, duplicates, quarantined FROM file_ingest_log WHERE query_name = '"'"'simple_v1'"'"' ORDER BY landed_at) TO STDOUT WITH CSV HEADER"' > "$EV/file_latency.csv"
python tools/latency_stats.py "$EV/file_latency.csv" | tee "$EV/summary.txt" | tee -a "$EV/timeline.log"
grep '^{' checkpoints/logs/$Q.log > "$EV/ingester.log" || true
echo "archive_failed lines in log: $(grep -c archive_failed "$EV/ingester.log")" | tee -a "$EV/timeline.log"
bash scripts/stop_python_ingester.sh >/dev/null 2>&1
step "done; evidence in $EV"
