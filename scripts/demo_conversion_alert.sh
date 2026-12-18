#!/usr/bin/env bash
# Demo of the improvement (docs/improvement.md): the "carts filling, nobody buying" alert.
# SIMULATION: tools/simulate_stalled_promo.py withholds one category's purchase rows for a
# window of minutes, the rest of the feed is untouched. Clean test state first.
#   scripts/demo_conversion_alert.sh
# Evidence: evidence/improvement_demo/
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
EV=evidence/improvement_demo; rm -rf "$EV"; mkdir -p "$EV"
step() { echo "$(date -u +%FT%T.%3NZ) $*" | tee -a "$EV/timeline.log"; }
psqlq() { docker compose exec -T db sh -c "psql -U \"\$POSTGRES_USER\" -d \"\$POSTGRES_DB\" -At -c \"$1\"" | tr -d '\r'; }
CAT="Phones and Accessories"; MIN=26; BAD_FROM=12; BAD_TO=19
WATCH_ARGS="--interval 30 --window-min 5 --baseline-min 10 --min-carts 30 --fire-after 3 --clear-after 3"

step "reset test state; start the streaming job"
docker rm -f kloudkart_conversion >/dev/null 2>&1
bash scripts/reset_test_env.sh --yes >/dev/null
docker compose --profile alerts up -d mailpit >/dev/null 2>&1
bash scripts/apply_sql.sh >/dev/null 2>&1
bash scripts/start_spark_ingester.sh v1 | tee -a "$EV/timeline.log"
psqlq "truncate promotions"
psqlq "insert into promotions values ('Phone accessories flash sale', '$CAT', now(), now() + interval '2 hours')"
step "promotion recorded: $(psqlq "select name||' / '||category||' / '||starts_at||' -> '||ends_at from promotions")"
step "start conversion watch: $WATCH_ARGS"
docker compose run -d --no-deps --name kloudkart_conversion spark \
  python3 -u /opt/kloudkart/jobs/alerts/conversion_alert.py $WATCH_ARGS >/dev/null
step "start feed scenario: $MIN min, $CAT purchases withheld in minutes $BAD_FROM-$BAD_TO"
python -u tools/simulate_stalled_promo.py --minutes $MIN --bad-from $BAD_FROM --bad-to $BAD_TO --category "$CAT" \
  > "$EV/scenario.log" 2>&1
step "feed ended; $(tail -1 "$EV/scenario.log")"
sleep 150
docker logs kloudkart_conversion > "$EV/watch.log" 2>&1
docker rm -f kloudkart_conversion >/dev/null
step "watch stopped"
docker compose exec -T spark python3 -c "
import json, urllib.request
d = json.load(urllib.request.urlopen('http://mailpit:8025/api/v1/messages?limit=200'))
for m in sorted(d['messages'], key=lambda m: m['Created']):
    if any(t['Address'].startswith('promotions-team') for t in m['To']):
        full = json.load(urllib.request.urlopen('http://mailpit:8025/api/v1/message/' + m['ID']))
        print('=' * 70); print(m['Created'], '|', m['Subject']); print(full['Text'])
" > "$EV/emails.txt"
grep -E "^20" "$EV/emails.txt" | tee -a "$EV/timeline.log"
psqlq "select date_trunc('minute', window_start) as minute, sum(add_to_carts) carts, sum(purchases) buys from scoreboard_minute where category='$CAT' group by 1 order by 1" > "$EV/phones_per_minute.txt"
docker compose exec -T spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query stream_v1 --wait-idle 120 > "$EV/reconcile.txt" 2>&1
step "reconcile: $(tail -1 "$EV/reconcile.txt")"
bash scripts/stop_spark_ingester.sh >/dev/null
step "demo end"
