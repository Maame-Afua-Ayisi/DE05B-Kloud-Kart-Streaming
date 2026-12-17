#!/usr/bin/env bash
# Repeatable load test. For each asked rate: clean state -> start engine ->
# generator --rate R for STEP_MIN minutes -> wait for drain -> collect.
#   ENGINE=spark|simple STEP_MIN=3 scripts/loadtest.sh 25 50 100 250 500 1000 2000 5000 10000
# Stops early when p95 > 30 s, or the generator achieves < 80% of the asked rate.
# Output: docs/evidence/loadtest_<engine>/<rate>/... and loadtest_<engine>.csv
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
ENGINE=${ENGINE:-spark}; STEP_MIN=${STEP_MIN:-3}; MAXF=${MAXF:-1000}; POLL=${POLL:-5}
DRAIN_MAX=${DRAIN_MAX:-600}
ROOT=docs/evidence/loadtest_$ENGINE; mkdir -p "$ROOT"
CSV=docs/evidence/loadtest_$ENGINE.csv
[ -f "$CSV" ] || echo "engine,asked_eps,achieved_eps,step_min,files,rows,p50_s,p95_s,max_s,files_over_30s,pending_at_gen_end,drain_s,spark_cpu_avg_pct,spark_cpu_max_pct,spark_mem_max,db_cpu_max_pct,reconcile,settings" > "$CSV"
if [ "$ENGINE" = spark ]; then Q=stream_v1; else Q=simple_v1; fi

stop_engine() {
  bash scripts/stop_job.sh >/dev/null
  docker compose exec -T spark pkill -f simple_ingester.py >/dev/null 2>&1 || true
}
for R in "$@"; do
  D=$ROOT/$R; rm -rf "$D"; mkdir -p "$D"
  echo "=== $ENGINE rate=$R $(date -u +%FT%TZ)"
  stop_engine
  bash scripts/reset_test_env.sh --yes >/dev/null
  : > checkpoints/logs/stream_v1.log
  if [ "$ENGINE" = spark ]; then
    SETTINGS="maxFilesPerTrigger=$MAXF trigger=5s local[2]"
    bash scripts/start_job.sh v1 --max-files-per-trigger "$MAXF" >/dev/null
    for i in $(seq 1 60); do grep -q query_started checkpoints/logs/stream_v1.log && break; sleep 2; done
  else
    SETTINGS="poll=${POLL}s settle=1s max_files=$MAXF"
    docker compose exec -d spark bash -c "python3 -u /opt/kloudkart/jobs/simple_ingester.py --poll $POLL --max-files $MAXF >> /opt/kloudkart/checkpoints/logs/simple_v1.log 2>&1"
    sleep 3
  fi
  tools/sample_stats.sh "$D/stats.csv" $(( STEP_MIN*60 + DRAIN_MAX )) 5 &
  STATS=$!
  date -u +%FT%TZ > "$D/gen_start.txt"
  python -u event_generator.py --cohort cohort_1 --out landing --rate "$R" --minutes "$STEP_MIN" > "$D/generator.log" 2>&1
  GEN_END=$(date +%s); date -u +%FT%TZ > "$D/gen_end.txt"
  LANDED=$(find landing checkpoints/landing_archive -name 'events_*.csv' 2>/dev/null | wc -l)
  PENDING=$(docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c \"select count(*) from file_ingest_log where query_name='$Q'\"" | tr -d '\r')
  PENDING=$(( LANDED - PENDING ))
  DRAIN=-1
  while [ $(( $(date +%s) - GEN_END )) -lt "$DRAIN_MAX" ]; do
    C=$(docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c \"select count(*) from file_ingest_log where query_name='$Q'\"" | tr -d '\r')
    if [ "$C" -ge "$LANDED" ]; then DRAIN=$(( $(date +%s) - GEN_END )); break; fi
    sleep 2
  done
  kill $STATS 2>/dev/null; wait $STATS 2>/dev/null
  docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile.py --query $Q --grace 100000 > "$D/reconcile.txt" 2>&1
  REC=$(tail -1 "$D/reconcile.txt" | sed 's/RESULT: //; s/,/;/g')
  docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -c \"\\copy (SELECT source_file, batch_id, landed_at, committed_at, latency_s, data_rows FROM file_ingest_log WHERE query_name='$Q' ORDER BY landed_at) TO STDOUT WITH CSV HEADER\"" > "$D/file_latency.csv"
  cp checkpoints/logs/${Q}.log "$D/engine.log" 2>/dev/null || true
  stop_engine
  ROW=$(python tools/loadtest_row.py "$D" "$ENGINE" "$R" "$STEP_MIN" "$PENDING" "$DRAIN" "$REC" "$SETTINGS")
  echo "$ROW" | tee -a "$CSV"
  P95=$(echo "$ROW" | cut -d, -f8); ACH=$(echo "$ROW" | cut -d, -f3)
  if python -c "import sys; p=float('$P95' or 1e9); a=float('$ACH' or 0); sys.exit(0 if (p>30 or a<0.8*$R or $DRAIN<0) else 1)"; then
    echo "=== stopping: freshness broke or generator could not keep up (p95=$P95 achieved=$ACH drain=$DRAIN)"; break
  fi
done
