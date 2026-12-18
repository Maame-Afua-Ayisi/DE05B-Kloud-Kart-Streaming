#!/usr/bin/env bash
# One-screen health check for the on-call person. Read-only.
#   scripts/status.sh [version]      (default v1)
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
V="${1:-v1}"; Q="stream_$V"; { [ "$V" = simple ] || [ "$V" = python ]; } && Q=simple_v1   # "python"/"simple" = the plain Python ingester (ADR-004)
echo "== $(date -u +%FT%TZ)  query=$Q"
echo "-- containers"; docker compose ps --format '{{.Name}}  {{.Status}}'
docker ps --filter name=kloudkart_freshness --format '{{.Names}}  {{.Status}}'
echo "-- job process (spark container)"
docker compose exec -T spark pgrep -af "spark_ingester.py --version $V" | grep -v pgrep || echo "NOT RUNNING"
echo "-- checkpoint checkpoints/$Q: newest offset vs newest commit (offset > commit = a batch in flight or interrupted)"
O=$(ls checkpoints/$Q/offsets 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1); C=$(ls checkpoints/$Q/commits 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1)
echo "offsets/ newest=${O:-none}   commits/ newest=${C:-none}"
echo "-- database"
docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -X -q' <<SQL
\pset footer off
SELECT batch_id AS last_batch, committed_at, round(extract(epoch FROM now()-committed_at)) AS age_s,
       files, data_rows, inserted, duplicates, quarantined, round(extract(epoch FROM committed_at-started_at)::numeric,2) AS took_s
FROM batch_ledger WHERE query_name='$Q' ORDER BY batch_id DESC LIMIT 1;
SELECT count(*) AS files_last_10min,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_s)::numeric,1) AS p50_s,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_s)::numeric,1) AS p95_s,
       round(max(latency_s)::numeric,1) AS max_s
FROM file_ingest_log WHERE query_name='$Q' AND committed_at > now() - interval '10 minutes';
SQL
echo "-- landing: files not yet committed"
docker compose exec -T spark python3 - "$Q" <<'PY'
import os, sys, time, psycopg
q = sys.argv[1]; d = "/opt/kloudkart/landing"
files = {f: os.path.getmtime(os.path.join(d, f)) for f in os.listdir(d) if f.startswith("events_")}
with psycopg.connect() as c:
    done = {r[0] for r in c.execute("SELECT source_file FROM file_ingest_log WHERE source_file = ANY(%s)", (list(files),))}   # any version
pend = {f: m for f, m in files.items() if f not in done}
age = max((time.time() - m for m in pend.values()), default=0)
print(f"landed={len(files)} pending={len(pend)} oldest_pending_age_s={age:.0f}")
PY
echo "-- Spark UI: http://localhost:${SPARK_UI_PORT:-4042}  (while the job runs)"
echo "-- last job log lines"; grep '^{' checkpoints/logs/$Q.log 2>/dev/null | tail -3
