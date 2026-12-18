#!/usr/bin/env bash
# Repeatable load test. For each asked rate: clean state -> start engine ->
# generator --rate R for STEP_MIN minutes -> wait for drain -> collect.
#   ENGINE=spark|simple STEP_MIN=3 scripts/load_test.sh 25 50 100 250 500 1000 2000 5000 10000
# FS=volume: landing on the Docker volume spark_landing instead of the Windows
#   bind mount (docker-compose.yml comment). Needs the spark container created with
#   LANDING_DIR=spark_landing (this script recreates it). The generator runs in its
#   own container (docker compose run) so it does not share Spark's 2-CPU quota.
# Stops early when steady-state p95 (files landing >= 60 s after the first) > 30 s, or the generator achieves < 80% of the asked rate.
# Output: evidence/loadtest_<engine>/<rate>/... and loadtest_<engine>.csv
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
ENGINE=${ENGINE:-spark}; STEP_MIN=${STEP_MIN:-3}; MAXF=${MAXF:-1000}; POLL=${POLL:-5}
DRAIN_MAX=${DRAIN_MAX:-600}; FS=${FS:-bind}
TAG=$ENGINE; [ "$ENGINE" = simple ] && [ "$POLL" != 5 ] && TAG=${TAG}_poll$POLL; [ "$FS" = volume ] && TAG=${TAG}_volume
[ -n "${TAG_SUFFIX:-}" ] && TAG=${TAG}_$TAG_SUFFIX   # e.g. TAG_SUFFIX=archive: a re-test that must not overwrite earlier results
ROOT=evidence/loadtest_$TAG; mkdir -p "$ROOT"
CSV=evidence/loadtest_$TAG.csv
if [ "$FS" = volume ]; then
  export LANDING_DIR=spark_landing          # compose: mount the named volume at /opt/kloudkart/landing
  IN=/opt/kloudkart/landing/in; ARCH=/opt/kloudkart/landing/archive   # same filesystem, archive not under the source
  docker compose up -d spark >/dev/null 2>&1
  JOBFS="--landing $IN --archive-dir $ARCH"; RECFS="--landing $IN --archive $ARCH"; SIMPLEFS="--landing $IN --archive-dir $ARCH"
else
  unset LANDING_DIR; docker compose up -d spark >/dev/null 2>&1   # back to the bind mount from .env if it was switched
  IN=landing; JOBFS=""; RECFS=""; SIMPLEFS=""
fi
landed_count() {   # unique names: while Spark archives a file it can briefly exist in both folders
  if [ "$FS" = volume ]; then
    docker compose exec -T spark sh -c "find $IN $ARCH -name 'events_*.csv' 2>/dev/null | sed 's#.*/##' | sort -u | wc -l" | tr -d '\r '
  else
    find landing checkpoints/landing_archive -name 'events_*.csv' 2>/dev/null | sed 's#.*/##' | sort -u | wc -l
  fi
}
[ -f "$CSV" ] || echo "engine,asked_eps,achieved_eps,step_min,files,rows,p50_s,p95_s,max_s,files_over_30s,pending_at_gen_end,drain_s,spark_cpu_avg_pct,spark_cpu_max_pct,spark_mem_max,db_cpu_max_pct,reconcile,settings,steady_files,steady_p50_s,steady_p95_s,steady_max_s" > "$CSV"
if [ "$ENGINE" = spark ]; then Q=stream_v1; else Q=simple_v1; fi

stop_engine() {
  bash scripts/stop_spark_ingester.sh >/dev/null
  docker compose exec -T spark pkill -f python_ingester.py >/dev/null 2>&1 || true
}
for R in "$@"; do
  D=$ROOT/$R; rm -rf "$D"; mkdir -p "$D"
  echo "=== $ENGINE rate=$R $(date -u +%FT%TZ)"
  stop_engine
  bash scripts/reset_test_env.sh --yes >/dev/null
  [ "$FS" = volume ] && docker compose exec -T spark sh -c "rm -rf $IN $ARCH && mkdir -p $IN"
  : > checkpoints/logs/stream_v1.log
  if [ "$ENGINE" = spark ]; then
    SETTINGS="maxFilesPerTrigger=$MAXF trigger=5s local[2] fs=$FS"
    bash scripts/start_spark_ingester.sh v1 --max-files-per-trigger "$MAXF" $JOBFS >/dev/null
    for i in $(seq 1 60); do grep -q query_started checkpoints/logs/stream_v1.log && break; sleep 2; done
  else
    SETTINGS="poll=${POLL}s settle=1s max_files=$MAXF fs=$FS"
    docker compose exec -d spark bash -c "python3 -u /opt/kloudkart/jobs/ingest/python_ingester.py --poll $POLL --max-files $MAXF $SIMPLEFS >> /opt/kloudkart/checkpoints/logs/simple_v1.log 2>&1"
    sleep 3
  fi
  tools/sample_docker_stats.sh "$D/stats.csv" $(( STEP_MIN*60 + DRAIN_MAX )) 5 &
  STATS=$!
  date -u +%FT%TZ > "$D/gen_start.txt"
  if [ "$FS" = volume ]; then
    docker compose run --rm --no-deps -T spark python3 -u /opt/kloudkart/event_generator.py --cohort cohort_1 --out $IN --rate "$R" --minutes "$STEP_MIN" > "$D/generator.log" 2>&1
  else
    python -u event_generator.py --cohort cohort_1 --out landing --rate "$R" --minutes "$STEP_MIN" > "$D/generator.log" 2>&1
  fi
  GEN_END=$(date +%s); date -u +%FT%TZ > "$D/gen_end.txt"
  LANDED=$(landed_count)
  PENDING=$(docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c \"select count(*) from file_ingest_log where query_name='$Q'\"" | tr -d '\r')
  PENDING=$(( LANDED - PENDING ))
  DRAIN=-1
  while [ $(( $(date +%s) - GEN_END )) -lt "$DRAIN_MAX" ]; do
    C=$(docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c \"select count(*) from file_ingest_log where query_name='$Q'\"" | tr -d '\r')
    if [ "$C" -ge "$LANDED" ]; then DRAIN=$(( $(date +%s) - GEN_END )); break; fi
    sleep 2
  done
  kill $STATS 2>/dev/null; wait $STATS 2>/dev/null
  docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query $Q --grace 100000 $RECFS > "$D/reconcile.txt" 2>&1
  REC=$(tail -1 "$D/reconcile.txt" | sed 's/RESULT: //; s/,/;/g')
  docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -c \"\\copy (SELECT source_file, batch_id, landed_at, committed_at, latency_s, data_rows FROM file_ingest_log WHERE query_name='$Q' ORDER BY landed_at) TO STDOUT WITH CSV HEADER\"" > "$D/file_latency.csv"
  cp checkpoints/logs/${Q}.log "$D/engine.log" 2>/dev/null || true
  stop_engine
  ROW=$(python tools/loadtest_csv_row.py "$D" "$ENGINE" "$R" "$STEP_MIN" "$PENDING" "$DRAIN" "$REC" "$SETTINGS")
  echo "$ROW" | tee -a "$CSV"
  # P95 = steady-state p95 (column 21)
  P95=$(echo "$ROW" | cut -d, -f21); ACH=$(echo "$ROW" | cut -d, -f3)
  if python -c "import sys; p=float('$P95' or 1e9); a=float('$ACH' or 0); sys.exit(0 if (p>30 or a<0.8*$R or $DRAIN<0) else 1)"; then
    echo "=== stopping: freshness broke or generator could not keep up (p95=$P95 achieved=$ACH drain=$DRAIN)"; break
  fi
done
