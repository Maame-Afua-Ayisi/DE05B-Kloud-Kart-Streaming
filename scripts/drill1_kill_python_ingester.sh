#!/usr/bin/env bash
# Drill 1 rehearsal for the plain Python ingester (ADR-004): kill -9 it while its
# PostgreSQL write is running, restart it, reconcile against the feed.
# Expects a live feed and a running ingester (see scripts/start_python_ingester.sh).
#   scripts/drill1_kill_python_ingester.sh
# Evidence: evidence/drill1_simple_<ts>/
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
Q=simple_v1
TS=$(date -u +%Y%m%dT%H%M%SZ); EV=evidence/drill1_simple_$TS; mkdir -p "$EV"
step() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$EV/timeline.log"; }
psqlq() { docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c \"$1\"" | tr -d '\r'; }
step "rehearsal start, query=$Q"
# trigger inside the container: wait for the writer's statement to be active, then SIGKILL
PIDS=$(docker compose exec -T spark python3 - <<'PY' | tr -d '\r' | tail -1
import os, signal, subprocess, time, psycopg
conn = psycopg.connect(autocommit=True, application_name="drill_trigger")
end = time.time() + 120
while time.time() < end:
    hit = conn.execute("SELECT count(*) FROM pg_stat_activity WHERE application_name='kloudkart_stream' "
                       "AND state = 'active' AND (query ILIKE 'COPY stage_valid%%' OR query ILIKE '%%INSERT INTO raw_events%%' "
                       "OR query ILIKE '%%INSERT INTO scoreboard%%')").fetchone()[0]
    if hit:
        break
    time.sleep(0.005)
pids = subprocess.run(["pgrep", "-f", "python_ingester.py"], capture_output=True, text=True).stdout.split()
for p in pids:
    try: os.kill(int(p), signal.SIGKILL)
    except ProcessLookupError: pass
print(" ".join(pids))
PY
)
step "KILL -9 sent (inside the container) to pid(s) $PIDS"
sleep 1
L=$(psqlq "select coalesce(max(batch_id),-1) from batch_ledger where query_name='$Q'")
F=$(psqlq "select count(*) from file_ingest_log where query_name='$Q'")
TX=$(psqlq "select count(*) from pg_stat_activity where application_name='kloudkart_stream'")
step "state after kill: ledger newest batch=$L ; files logged=$F ; writer DB sessions still open=$TX"
step "IN FLIGHT: batch $((L + 1)) was being written; its transaction rolled back, so none of its files are in file_ingest_log -> the restart re-reads them"
psqlq "select count(*) from raw_events" | sed 's/^/raw_events rows at kill: /' | tee -a "$EV/timeline.log"
sleep 5
step "RESTART: scripts/start_python_ingester.sh"
bash scripts/start_python_ingester.sh | tee -a "$EV/timeline.log"
sleep 25
grep '^{' checkpoints/logs/$Q.log | tail -15 > "$EV/ingester_log_after_restart.txt"
grep -E "\"batch_id\": $((L + 1))[,}]" checkpoints/logs/$Q.log | tail -1 | tee -a "$EV/timeline.log"
step "reconcile"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query "$Q" --wait-idle 120 | tee "$EV/reconcile.txt" | tail -1 | tee -a "$EV/timeline.log"
step "rehearsal end"
