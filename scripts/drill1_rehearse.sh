#!/usr/bin/env bash
# Drill 1 rehearsal: kill -9 the streaming job mid-batch, restart it the way the
# runbook says, prove with reconcile.py that nothing was lost or double-counted.
#   scripts/drill1_rehearse.sh [db|spark] [version]
#     db    : kill while the job holds an open PostgreSQL transaction (mid-write)
#     spark : kill when offsets/N exists but commits/N doesn't (batch N in flight)
# Evidence: docs/evidence/drill1_<ts>/
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
MODE=${1:-db}; V=${2:-v1}; Q=stream_$V
TS=$(date -u +%Y%m%dT%H%M%SZ); EV=docs/evidence/drill1_${MODE}_$TS; mkdir -p "$EV"
step() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$EV/timeline.log"; }
psqlq() { docker compose exec -T db sh -c "psql -X -At -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -c \"$1\"" | tr -d '\r'; }
step "rehearsal start, mode=$MODE query=$Q"
for i in $(seq 1 600); do
  if [ "$MODE" = db ]; then
    X=$(psqlq "select count(*) from pg_stat_activity where application_name='kloudkart_stream' and xact_start is not null and state <> 'idle'")
    [ "${X:-0}" -gt 0 ] && break
  else
    O=$(ls checkpoints/$Q/offsets | grep -E '^[0-9]+$' | sort -n | tail -1); C=$(ls checkpoints/$Q/commits | grep -E '^[0-9]+$' | sort -n | tail -1)
    [ "${O:-0}" != "${C:-0}" ] && break
  fi
  sleep 0.1
done
PIDS=$(docker compose exec -T spark pgrep -f "org.apache.spark.deploy.SparkSubmit.*stream_job.py --version $V" | tr '\n' ' ')
docker compose exec -T spark kill -9 $PIDS
step "KILL -9 sent to spark-submit pid(s) $PIDS"
docker compose exec -T spark pkill -9 -f "stream_job.py --version $V" 2>/dev/null
sleep 1
O=$(ls checkpoints/$Q/offsets | grep -E '^[0-9]+$' | sort -n | tail -1); C=$(ls checkpoints/$Q/commits | grep -E '^[0-9]+$' | sort -n | tail -1)
L=$(psqlq "select coalesce(max(batch_id),-1) from batch_ledger where query_name='$Q'")
TX=$(psqlq "select count(*) from pg_stat_activity where application_name='kloudkart_stream'")
step "state after kill: checkpoint offsets/ newest=$O commits/ newest=$C ; ledger newest batch=$L ; stream DB sessions still open=$TX"
if [ "$O" != "$C" ]; then
  if [ "$L" = "$O" ]; then step "IN FLIGHT: batch $O was COMMITTED in PostgreSQL but not in Spark's commit log -> on restart Spark re-runs $O, the ledger skips it"
  else step "IN FLIGHT: batch $O was planned (offset written) but its PostgreSQL transaction never committed (rolled back) -> on restart Spark re-runs $O in full, once"; fi
else step "no batch in flight at the instant of the kill (offset == commit == $O)"; fi
psqlq "select count(*) from raw_events" | sed 's/^/raw_events rows at kill: /' | tee -a "$EV/timeline.log"
sleep 5
QS=$(grep -c query_started checkpoints/logs/$Q.log)
step "RESTART per runbook: scripts/start_job.sh $V"
bash scripts/start_job.sh "$V" | tee -a "$EV/timeline.log"
for i in $(seq 1 60); do [ "$(grep -c query_started checkpoints/logs/$Q.log)" -gt "$QS" ] && break; sleep 2; done
step "job restarted"
sleep 25
grep '^{' checkpoints/logs/$Q.log | tail -25 > "$EV/job_log_after_restart.txt"
grep -E "\"batch_id\": ${O:-0}[,}]" checkpoints/logs/$Q.log | grep -E "batch_committed|batch_skipped" | tee -a "$EV/timeline.log"
step "reconcile"
docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --query "$Q" --wait-idle 120 | tee "$EV/reconcile.txt" | tail -1 | tee -a "$EV/timeline.log"
step "rehearsal end"
