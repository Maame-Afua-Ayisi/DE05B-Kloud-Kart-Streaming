#!/usr/bin/env bash
# Demonstrate the freshness alert on a real run: FIRING when the job is
# stopped while files keep landing, RESOLVED after restart, FEED QUIET when
# the feed stops. Evidence -> evidence/freshness_demo/
#   scripts/demo_freshness_alert.sh
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
EV=evidence/freshness_demo; rm -rf "$EV"; mkdir -p "$EV"
step() { echo "$(date -u +%FT%TZ) $*" | tee -a "$EV/timeline.log"; }
bash scripts/reset_test_env.sh --yes > /dev/null
: > checkpoints/logs/stream_v1.log
curl -s -X DELETE http://localhost:8025/api/v1/messages > /dev/null
bash scripts/start_freshness_alert.sh --quiet-after 120 > /dev/null 2>&1
step "monitor (re)started: threshold 30 s, interval 15 s, fire after 2, clear after 2, remind 15 min, quiet-after 120 s (demo value; production default 600 s)"
bash scripts/start_spark_ingester.sh v1 > /dev/null
for i in $(seq 1 60); do grep -q query_started checkpoints/logs/stream_v1.log && break; sleep 2; done
step "job started"
python -u event_generator.py --cohort cohort_1 --out landing --minutes 7 > "$EV/generator.log" 2>&1 &
GEN=$!
step "generator started (7 min)"
sleep 120
step "STOPPING the job (simulated failure) while files keep landing"
bash scripts/stop_spark_ingester.sh | tee -a "$EV/timeline.log"
sleep 120
step "RESTARTING the job per runbook: scripts/start_spark_ingester.sh v1"
bash scripts/start_spark_ingester.sh v1 | tee -a "$EV/timeline.log"
wait $GEN
step "generator finished; feed now silent"
sleep 200
step "collecting evidence"
docker logs kloudkart_freshness > "$EV/monitor.log" 2>&1
curl -s http://localhost:8025/api/v1/messages > "$EV/mailpit_messages.json"
python - "$EV" <<'PY' | tee -a "$EV/timeline.log"
import json, sys, urllib.request
ev = sys.argv[1]
msgs = json.load(open(f"{ev}/mailpit_messages.json"))["messages"]
with open(f"{ev}/emails.txt", "w") as out:
    for m in sorted(msgs, key=lambda m: m["Created"]):
        body = urllib.request.urlopen(f"http://localhost:8025/api/v1/message/{m['ID']}").read()
        text = json.loads(body)["Text"]
        print(f"email {m['Created']}  {m['Subject']}")
        out.write(f"=== {m['Created']}  To: {m['To'][0]['Address']}  Subject: {m['Subject']}\n{text}\n")
PY
grep '^{' checkpoints/logs/stream_v1.log > "$EV/job.log"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py | tail -1 | tee -a "$EV/timeline.log"
step "demo end"
