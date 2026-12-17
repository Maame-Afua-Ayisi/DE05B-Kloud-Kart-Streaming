#!/usr/bin/env bash
# Drill 2: ship a scoreboard change the running query's checkpoint can't absorb.
#
#   scripts/drill2_ship.sh <old_version> <new_version> <new_scoreboard_spec> [keep_old=yes|no]
#   e.g. scripts/drill2_ship.sh v1 v2 "scoreboard_5min:5 minutes:"
#        scripts/drill2_ship.sh v1 v2 "scoreboard_minute_city:1 minute:city"
#
# Steps (each logged with a UTC timestamp to docs/evidence/drill2_<new>_<ts>/steps.log):
#   1. stop the old job gracefully; record the cut-over point (last ledger batch,
#      DB time, files still in landing)
#   2. archive the old checkpoint (move, never delete) -> checkpoints/archive/
#   3. create the new scoreboard table (+ sql/ file for reproducibility)
#   4. backfill it from raw_events (all history: the old job is stopped, so
#      nothing is writing; the upsert is idempotent)
#   5. start the new version on a NEW checkpoint, maintaining old + new
#      scoreboards side by side (keep_old=yes) so they can be compared
#   6. wait for it to catch up, then reconcile both versions + roll-up check
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
OLD=$1; NEW=$2; SPEC=$3; KEEP=${4:-yes}
TS=$(date -u +%Y%m%dT%H%M%SZ); EV=docs/evidence/drill2_${NEW}_$TS; mkdir -p "$EV"
step() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$EV/steps.log"; }
psqlc() { docker compose exec -T db sh -c 'psql -v ON_ERROR_STOP=1 -X -q -U "$POSTGRES_USER" -d "$POSTGRES_DB" '"$1"; }
OLD_SPECS=$(grep -o '"scoreboards": \[[^]]*\]' checkpoints/logs/stream_$OLD.log | tail -1 || true)
step "0 begin: old=stream_$OLD new=stream_$NEW new_spec='$SPEC' keep_old=$KEEP (old job was maintaining: $OLD_SPECS)"
docker compose exec -T spark python3 -c "import sys; sys.path.insert(0,'/opt/kloudkart/jobs'); import scoreboard as SB; print(SB.get(sys.argv[1]))" "$SPEC" | tee -a "$EV/steps.log"

step "1 stopping stream_$OLD gracefully"
bash scripts/stop_job.sh | tee -a "$EV/steps.log"
psqlc "-At -F ' '" <<SQL | tee -a "$EV/cutover.txt" "$EV/steps.log"
SELECT 'cutover_db_time', clock_timestamp();
SELECT 'last_committed_batch', batch_id, committed_at FROM batch_ledger WHERE query_name='stream_$OLD' ORDER BY batch_id DESC LIMIT 1;
SELECT 'raw_events_rows', count(*), 'max_ingested_at', max(ingested_at) FROM raw_events;
SQL
ls landing | grep '^events_' > "$EV/landing_files_at_cutover.txt" || true
step "1 files still in landing at cut-over (re-read by $NEW; PK makes any overlap a no-op): $(wc -l < "$EV/landing_files_at_cutover.txt")"
O=$(ls checkpoints/stream_$OLD/offsets 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1); C=$(ls checkpoints/stream_$OLD/commits 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1)
step "1 old checkpoint: newest offset=$O newest commit=$C"

step "2 archiving old checkpoint (not deleting)"
mkdir -p checkpoints/archive
mv "checkpoints/stream_$OLD" "checkpoints/archive/stream_${OLD}_$TS"
step "2 checkpoints/stream_$OLD -> checkpoints/archive/stream_${OLD}_$TS"

step "3 creating new scoreboard table"
N=$(ls sql | grep -E '^[0-9]{3}_' | sort | tail -1 | cut -c1-3); N=$(printf '%03d' $((10#$N + 1)))
TABLE=$(docker compose exec -T spark python3 -c "import sys; sys.path.insert(0,'/opt/kloudkart/jobs'); import scoreboard as SB; print(SB.get(sys.argv[1])['table'])" "$SPEC" | tr -d '\r')
docker compose exec -T spark python3 -c "import sys; sys.path.insert(0,'/opt/kloudkart/jobs'); import scoreboard as SB; print('-- Drill 2 ($NEW): ' + sys.argv[1]); print(SB.ddl(SB.get(sys.argv[1])))" "$SPEC" | tr -d '\r' > "sql/${N}_${TABLE}.sql"
psqlc "" < "sql/${N}_${TABLE}.sql"
step "3 created $TABLE (sql/${N}_${TABLE}.sql)"

step "4 backfilling $TABLE from raw_events"
docker compose exec -T spark python3 - "$SPEC" <<'PY' | tee -a "$EV/steps.log"
import sys, time; sys.path.insert(0, "/opt/kloudkart/jobs")
import psycopg, scoreboard as SB
spec = SB.get(sys.argv[1]); t = time.time()
with psycopg.connect() as c:
    c.execute("SET TIME ZONE 'UTC'")
    n = c.execute(SB.backfill_sql(spec)).rowcount
print(f"backfill upserted {n} windows into {spec['table']} in {time.time()-t:.2f}s")
PY

SPECS_ARG="$SPEC"; [ "$KEEP" = yes ] && SPECS_ARG="v1,$SPEC"
step "5 starting stream_$NEW on new checkpoint checkpoints/stream_$NEW, scoreboards=$SPECS_ARG"
bash scripts/start_job.sh "$NEW" --scoreboards "$SPECS_ARG" | tee -a "$EV/steps.log"
for i in $(seq 1 60); do grep -q query_started "checkpoints/logs/stream_$NEW.log" 2>/dev/null && break; sleep 2; done
if ! grep -q query_started "checkpoints/logs/stream_$NEW.log" 2>/dev/null; then
  step "5 FAILED: stream_$NEW did not start. Last log lines:"; tail -5 "checkpoints/logs/stream_$NEW.log" | tee -a "$EV/steps.log"
  step "   v1 is stopped and its checkpoint archived; fix the cause and re-run step 5 by hand (runbook section 6)"; exit 1
fi
step "5 stream_$NEW started"

step "6 waiting for catch-up, then reconciling both versions"
sleep 20
docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --query "stream_$OLD,stream_$NEW" \
  --scoreboards "$SPECS_ARG" --wait-idle 120 | tee "$EV/reconcile.txt" | tee -a "$EV/steps.log"
step "6 done. Old checkpoint kept at checkpoints/archive/stream_${OLD}_$TS until the new version is proven (runbook: when to delete)"
