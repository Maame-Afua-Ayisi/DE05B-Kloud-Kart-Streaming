#!/usr/bin/env bash
# TEST USE ONLY. Wipes the pipeline's state for a clean measured run:
# stops both ingesters, empties every pipeline table, deletes ./landing/*, the
# archive of processed files (checkpoints/landing_archive) and the given checkpoint(s).
# Generator runs of the same cohort re-use event ids (data_findings F-14), so each
# measured run starts here.
#   scripts/reset_test_env.sh --yes [checkpoint_name ...]   (default stream_v1)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
[ "${1:-}" = "--yes" ] || { echo "refusing: pass --yes (this deletes data)"; exit 1; }
shift

# 1. nothing may write while the tables are emptied: stop BOTH engines
bash scripts/stop_spark_ingester.sh
bash scripts/stop_python_ingester.sh

# 2. empty the pipeline tables (schema kept; promotions is configuration, so it stays)
#    events:      raw_events, quarantine
#    bookkeeping: batch_ledger, file_ingest_log, repair_log
#    scoreboards: every scoreboard* table, including ones added in Drill 2
docker compose exec -T db sh -c 'psql -v ON_ERROR_STOP=1 -q -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
DO $$
DECLARE
  pipeline_tables text[] := ARRAY['raw_events', 'quarantine',
                                  'batch_ledger', 'file_ingest_log', 'repair_log'];
  t text;
BEGIN
  FOR t IN SELECT tablename FROM pg_tables
           WHERE schemaname = 'public'
             AND (tablename = ANY (pipeline_tables) OR tablename LIKE 'scoreboard%')
  LOOP
    EXECUTE format('TRUNCATE %I', t);
  END LOOP;
END $$;
SQL

# 3. files: a failed delete must stop the reset, or a measured run starts on stale files
mkdir -p landing
find landing -mindepth 1 -delete
rm -rf checkpoints/landing_archive
for checkpoint in "${@:-stream_v1}"; do
  rm -rf "checkpoints/$checkpoint"
done
echo "reset done: tables empty, landing empty, checkpoint(s) ${*:-stream_v1} removed"
