#!/usr/bin/env bash
# TEST USE ONLY. Wipes the pipeline's state for a clean measured run:
# stops the job, empties every pipeline table, deletes ./landing/*, the archive of processed files (checkpoints/landing_archive) and the
# given checkpoint. Generator runs of the same cohort re-use event ids
# (data_findings F-14), so each measured run starts here.
#   scripts/reset_test_env.sh --yes [checkpoint_name ...]   (default stream_v1)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
[ "${1:-}" = "--yes" ] || { echo "refusing: pass --yes (this deletes data)"; exit 1; }
shift
bash scripts/stop_spark_ingester.sh
docker compose exec -T db sh -c 'psql -v ON_ERROR_STOP=1 -q -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
DO $$ DECLARE t text; BEGIN
  FOR t IN SELECT tablename FROM pg_tables WHERE schemaname='public'
             AND (tablename IN ('raw_events','quarantine','batch_ledger','file_ingest_log','repair_log')
                  OR tablename LIKE 'scoreboard%') LOOP
    EXECUTE format('TRUNCATE %I', t);
  END LOOP; END $$;
SQL
find landing -mindepth 1 -delete 2>/dev/null || true
rm -rf checkpoints/landing_archive
for c in "${@:-stream_v1}"; do rm -rf "checkpoints/$c"; done
echo "reset done: tables empty, landing empty, checkpoint(s) ${*:-stream_v1} removed"
