#!/usr/bin/env bash
# Drill 1 variant: the whole spark CONTAINER dies (SIGKILL), not just the job process.
# Expects the stream job running on a live feed.
#   scripts/drill1_kill_spark_container.sh [version]
# Evidence: evidence/drill1_container_<ts>/
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
V=${1:-v1}; Q=stream_$V
TS=$(date -u +%Y%m%dT%H%M%SZ); EV=evidence/drill1_container_$TS; mkdir -p "$EV"
step() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$EV/timeline.log"; }
psqlq() { docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c \"$1\"" | tr -d '\r'; }
newest() { ls "checkpoints/$Q/$1" 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1; }
step "rehearsal start, query=$Q; job state before: offsets=$(newest offsets) commits=$(newest commits) ledger=$(psqlq "select coalesce(max(batch_id),-1) from batch_ledger where query_name='$Q'")"
docker compose kill spark 2>&1 | tail -1 | tee -a "$EV/timeline.log"
step "spark container KILLED (SIGKILL to the container: job, Python workers and JVM all gone)"
sleep 1
O=$(newest offsets); C=$(newest commits)
L=$(psqlq "select coalesce(max(batch_id),-1) from batch_ledger where query_name='$Q'")
TX=$(psqlq "select count(*) from pg_stat_activity where application_name='kloudkart_stream'")
step "state after kill: offsets newest=$O commits newest=$C ; ledger newest=$L ; writer DB sessions still open=$TX"
if [ "$O" != "$C" ]; then
  if [ "$L" = "$O" ]; then step "IN FLIGHT: batch $O committed in PostgreSQL, not in Spark's commit log -> restart re-runs it, the ledger skips it"
  else step "IN FLIGHT: batch $O planned, its transaction never committed (rolled back) -> restart re-runs it in full, once"; fi
else step "no batch in flight at the instant of the kill (offset == commit == $O)"; fi
psqlq "select count(*) from raw_events" | sed 's/^/raw_events rows at kill: /' | tee -a "$EV/timeline.log"
sleep 5
step "RECOVER per runbook: docker compose up -d spark; scripts/start_spark_ingester.sh $V"
docker compose up -d spark 2>&1 | tail -1 | tee -a "$EV/timeline.log"
bash scripts/start_spark_ingester.sh "$V" 2>&1 | tee -a "$EV/timeline.log"
step "job restarted"
sleep 25
grep -E "\"batch_id\": ${O:-0}[,}]" checkpoints/logs/$Q.log | grep -E "batch_committed|batch_skipped" | tail -2 | tee -a "$EV/timeline.log"
step "rehearsal end (reconcile runs after the feed stops)"
