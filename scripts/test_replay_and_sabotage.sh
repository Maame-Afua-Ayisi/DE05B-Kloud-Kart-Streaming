#!/usr/bin/env bash
# Proves the duplicate-safety claims in ADR-001 / ADR-002 on the running pipeline:
#   1. replay: the generator's own --replay re-sends 30 already-processed files under
#      new names; the job must insert 0 rows and the reconciler must PASS.
#   2. sabotage: delete 5 raw events and inflate one scoreboard window by 3; the
#      reconciler must FAIL, --repair must restore both, the final run must PASS.
# Needs: db + spark up, stream_v1 running. Changes only test data.
# Evidence: evidence/replay_sabotage_<UTC timestamp>/
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
TS=$(date -u +%Y%m%dT%H%M%SZ)
EV="evidence/replay_sabotage_$TS"
mkdir -p "$EV"
psqlq() { docker compose exec -T db sh -c "psql -X -At -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -c \"$1\"" | tr -d '\r'; }
reconcile() { docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py "$@"; }
log() { echo "$(date -u +%H:%M:%S) $*" | tee -a "$EV/timeline.log"; }
counts() {
  log "$1: raw_events=$(psqlq 'select count(*) from raw_events')" \
      "ledger_inserted=$(psqlq "select coalesce(sum(inserted),0) from batch_ledger where query_name='stream_v1'")" \
      "files_logged=$(psqlq "select count(*) from file_ingest_log where query_name='stream_v1'")"
}

log "start; job must be idle first"
reconcile --wait-idle 120 > "$EV/0_reconcile_before.txt" || true
tail -1 "$EV/0_reconcile_before.txt" | tee -a "$EV/timeline.log"
counts "before replay"

# ---- 1. replay: last 60 processed files as the source, so --replay re-sends 30
LB=$(psqlq "select coalesce(max(batch_id),-1) from batch_ledger where query_name='stream_v1'")   # read BEFORE the upload: the job starts on it at once
SRC="checkpoints/replay_src_$TS"; mkdir -p "$SRC"   # relative: Windows Python cannot see /tmp
find checkpoints/landing_archive -name 'events_*.csv' | sort | tail -60 | xargs -I{} cp {} "$SRC/"
log "replay source: $(ls "$SRC" | head -1) .. $(ls "$SRC" | tail -1) ($(ls "$SRC" | wc -l) files)"
python event_generator.py --replay "$SRC" --out ./landing > "$EV/1_replay_generator.log" 2>&1
rm -rf "$SRC"
head -1 "$EV/1_replay_generator.log" | tee -a "$EV/timeline.log"
sleep 10
reconcile --wait-idle 180 > "$EV/2_reconcile_after_replay.txt" || true
tail -1 "$EV/2_reconcile_after_replay.txt" | tee -a "$EV/timeline.log"
psqlq "select batch_id, files, data_rows, inserted, duplicates from batch_ledger where query_name='stream_v1' and batch_id > $LB order by batch_id" \
  | sed 's/^/replay batch (id|files|rows|inserted|duplicates): /' | tee -a "$EV/timeline.log"
counts "after replay"

# ---- 2. sabotage
W=$(psqlq "select category || '|' || window_start from scoreboard_minute where purchases > 0 order by window_start desc limit 1")
CAT=${W%%|*}; WS=${W#*|}
log "sabotage: delete 5 raw events; add 3 purchases to scoreboard_minute ($CAT, $WS)"
psqlq "select event_id from raw_events order by event_id limit 5" > "$EV/3_deleted_event_ids.txt"
psqlq "delete from raw_events where event_id in (select event_id from raw_events order by event_id limit 5)" | tee -a "$EV/timeline.log"
psqlq "update scoreboard_minute set purchases = purchases + 3 where category = '$CAT' and window_start = '$WS'" | tee -a "$EV/timeline.log"
counts "after sabotage"
reconcile > "$EV/4_reconcile_sabotaged.txt" || true
log "sabotaged: $(grep -c '^FAIL' "$EV/4_reconcile_sabotaged.txt") FAIL lines; $(tail -1 "$EV/4_reconcile_sabotaged.txt")"

# ---- 3. repair, then prove
reconcile --repair > "$EV/5_reconcile_repair.txt" || true
grep '^repair' "$EV/5_reconcile_repair.txt" | tee -a "$EV/timeline.log" || true
reconcile > "$EV/6_reconcile_final.txt" || true
tail -1 "$EV/6_reconcile_final.txt" | tee -a "$EV/timeline.log"
counts "after repair"
log "done: $EV"
