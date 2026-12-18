#!/usr/bin/env bash
# One measured run, from a clean state: reset -> start job -> generator ->
# drain -> export per-file latency CSV -> reconcile.
#   scripts/measure_latency.sh <label> <generator args...>
#   e.g. scripts/measure_latency.sh normal20 --minutes 20
#        scripts/measure_latency.sh flash10  --minutes 10 --flash-sale
# Output: evidence/latency_<label>/{generator.log,file_latency.csv,stats.csv,reconcile.txt,job.log}
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
LABEL=$1; shift
OUT=evidence/latency_$LABEL; mkdir -p "$OUT"
JOB_ARGS=${JOB_ARGS:-}
bash scripts/reset_test_env.sh --yes
: > checkpoints/logs/stream_v1.log
bash scripts/start_spark_ingester.sh v1 $JOB_ARGS
for i in $(seq 1 60); do grep -q query_started checkpoints/logs/stream_v1.log && break; sleep 2; done
echo "job ready $(date -u +%FT%TZ)" | tee "$OUT/run.txt"
MIN=$(echo "$@" | sed -n 's/.*--minutes \([0-9.]*\).*/\1/p'); MIN=${MIN:-20}
tools/sample_docker_stats.sh "$OUT/stats.csv" "$(python -c "print(int(float('$MIN')*60+60))")" 5 &
STATS=$!
echo "generator start $(date -u +%FT%TZ): python event_generator.py --cohort cohort_1 --out landing $*" | tee -a "$OUT/run.txt"
python -u event_generator.py --cohort cohort_1 --out landing "$@" > "$OUT/generator.log" 2>&1
echo "generator end $(date -u +%FT%TZ)" | tee -a "$OUT/run.txt"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --wait-idle 120 > "$OUT/reconcile.txt" 2>&1 || true
wait $STATS || true
docker compose exec -T db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\copy (SELECT source_file, batch_id, landed_at, committed_at, latency_s, data_rows, inserted, duplicates, quarantined FROM file_ingest_log WHERE query_name = '"'"'stream_v1'"'"' ORDER BY landed_at) TO STDOUT WITH CSV HEADER"' > "$OUT/file_latency.csv"
grep '^{' checkpoints/logs/stream_v1.log > "$OUT/job.log" || true
python tools/latency_stats.py "$OUT/file_latency.csv" | tee "$OUT/summary.txt"
tail -1 "$OUT/reconcile.txt" | tee -a "$OUT/summary.txt"
