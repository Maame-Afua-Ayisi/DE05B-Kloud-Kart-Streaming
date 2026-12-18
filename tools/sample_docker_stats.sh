#!/usr/bin/env bash
# Sample docker stats for the spark and db containers every N seconds into a CSV.
#   tools/sample_docker_stats.sh <out.csv> <seconds_total> [interval]
OUT=$1; TOTAL=$2; IV=${3:-5}
echo "ts_utc,container,cpu_pct,mem_usage,mem_pct" > "$OUT"
END=$(( $(date +%s) + TOTAL ))
while [ "$(date +%s)" -lt "$END" ]; do
  TS=$(date -u +%FT%TZ)
  docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}},{{.MemPerc}}' \
      de05b-kloud-kart-streaming-spark-1 kloudkart_analytics | sed "s|^|$TS,|" >> "$OUT"
  sleep "$IV"
done
