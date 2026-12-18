#!/usr/bin/env bash
# Drill 1 rehearsal: kill -9 the streaming job mid-batch, restart it the way the
# runbook says, prove with reconcile.py that nothing was lost or double-counted.
#   scripts/drill1_kill_spark_job.sh [db|spark] [version]
#     db    : kill while the job holds an open PostgreSQL transaction (mid-write)
#     spark : kill when offsets/N exists but commits/N doesn't (batch N in flight)
# Evidence: evidence/drill1_<ts>/
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
MODE=${1:-db}; V=${2:-v1}; Q=stream_$V
TS=$(date -u +%Y%m%dT%H%M%SZ); EV=evidence/drill1_${MODE}_$TS; mkdir -p "$EV"
step() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$EV/timeline.log"; }
psqlq() { docker compose exec -T db sh -c "psql -X -At -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -c \"$1\"" | tr -d '\r'; }
step "rehearsal start, mode=$MODE query=$Q"
# The trigger runs INSIDE the spark container so it can react within milliseconds:
#   db    : the job's write statement is running (COPY into the stage table / INSERT into raw_events)
#   spark : offsets/N exists but commits/N doesn't
PIDS=$(docker compose exec -T spark python3 - "$MODE" "$Q" "$V" <<'PY' | tr -d '\r' | tail -1
import os, re, signal, subprocess, sys, time
mode, q, v = sys.argv[1:4]
cp = f"/opt/kloudkart/checkpoints/{q}"
def newest(d):
    ids = [int(x) for x in os.listdir(f"{cp}/{d}") if x.isdigit()]
    return max(ids) if ids else -1
conn = None
if mode == "db":
    import psycopg
    conn = psycopg.connect(autocommit=True, application_name="drill_trigger")
end = time.time() + 120
while time.time() < end:
    if mode == "db":
        hit = conn.execute("SELECT count(*) FROM pg_stat_activity WHERE application_name='kloudkart_stream' "
                           "AND state = 'active' AND (query ILIKE 'COPY stage_valid%%' OR query ILIKE '%%INSERT INTO raw_events%%' "
                           "OR query ILIKE '%%INSERT INTO scoreboard%%')").fetchone()[0]
    else:
        hit = newest("offsets") > newest("commits")
    if hit:
        break
    time.sleep(0.005)
pids = subprocess.run(["pgrep", "-f", f"spark_ingester.py --version {v}"], capture_output=True, text=True).stdout.split()
for p in pids:
    try: os.kill(int(p), signal.SIGKILL)
    except ProcessLookupError: pass
print(" ".join(pids))
PY
)
step "KILL -9 sent (inside the container) to pid(s) $PIDS"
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
step "RESTART per runbook: scripts/start_spark_ingester.sh $V"
bash scripts/start_spark_ingester.sh "$V" | tee -a "$EV/timeline.log"
for i in $(seq 1 60); do [ "$(grep -c query_started checkpoints/logs/$Q.log)" -gt "$QS" ] && break; sleep 2; done
step "job restarted"
sleep 25
grep '^{' checkpoints/logs/$Q.log | tail -25 > "$EV/job_log_after_restart.txt"
grep -E "\"batch_id\": ${O:-0}[,}]" checkpoints/logs/$Q.log | grep -E "batch_committed|batch_skipped" | tee -a "$EV/timeline.log"
step "reconcile"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query "$Q" --wait-idle 120 | tee "$EV/reconcile.txt" | tail -1 | tee -a "$EV/timeline.log"
step "rehearsal end"
