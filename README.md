# Kloud Kart: live shopper events (Module 5B)

A Spark Structured Streaming job that picks up the storefront's CSV micro-batches as they land and makes them queryable in PostgreSQL. It is duplicate-safe for raw events and for the per-category scoreboard, quarantines malformed rows, has a freshness alert, and comes with a plain-Python reconciler that proves the numbers against the files.

## Reproduce end to end

Needs Docker (Desktop) and Python 3 on the host. On Windows, use **Git Bash**.

```bash
# 1. credentials: copy the template and fill in the two passwords yourself (never commit .env)
cp .env.example .env

# 2. containers: PostgreSQL + Spark 4.1.3 (2 CPUs, 4 GB)
docker compose up -d --build

# 3. schema: every table and view the job writes or reads (idempotent)
bash scripts/apply_sql.sh

# 4. the streaming job (spark-submit inside the spark container, detached)
bash scripts/start_job.sh v1
#    the same thing by hand:
#    docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_job.py --version v1

# 5. the feed
python event_generator.py --cohort <your-cohort> --out ./landing
```

Then:

```bash
bash scripts/status.sh                                   # health at a glance
bash scripts/start_monitor.sh                            # freshness alert -> http://localhost:8025
docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py --wait-idle 120   # proof: PASS/FAIL
```

Query the scoreboard (e.g. `docker compose exec db psql -U kloudkart -d kloudkart`; psql uses the container's local socket, so no password is typed):

```sql
SELECT * FROM scoreboard_today_totals;     -- per category: views, cart adds, purchases, units, GHS, cart->purchase
SELECT * FROM scoreboard_today ORDER BY window_start DESC LIMIT 20;   -- 1-minute windows
SELECT * FROM daily_purchases;             -- Finance figure per UTC day, provisional/final
```

**Windows:** the scripts set `MSYS_NO_PATHCONV=1`, because Git Bash otherwise rewrites `/opt/...` arguments into Windows paths. If port 4040 is taken, set `SPARK_UI_PORT` in `.env` (this machine uses 4042).

## Layout

| Path | What |
|---|---|
| `jobs/stream_job.py` | the streaming job: file source → parse → one PostgreSQL transaction per micro-batch |
| `jobs/parsing.py` | the cleaning and quarantine rules, in Python and as the Spark mirror |
| `jobs/pg_writer.py`, `jobs/scoreboard.py` | the transactional write; the scoreboard recompute |
| `jobs/reconcile.py` | independent check of the database against the files (`--repair`) |
| `jobs/freshness_monitor.py` | the freshness alert (separate process) |
| `jobs/conversion_watch.py` | improvement: "carts not converting" alert |
| `jobs/simple_ingester.py` | the plain Python ingester: same tables and guarantees, no Spark. **Recommended for production in ADR-004**. Start with `scripts/start_simple.sh` (runbook 2a) |
| `sql/` | schema and views, applied in order by `scripts/apply_sql.sh` |
| `scripts/` | start/stop/status, monitor, load test (`loadtest.sh`), latency run, drill rehearsals (`drill1_rehearse.sh`, `drill1_simple.sh`, `drill2_ship.sh`), improvement demo (`improvement_demo.sh`) |
| `tools/` | feed analysis, partial-write watcher, stats sampling, scenario simulator |
| `decisions/` | ADRs |
| `docs/` | data findings, latency report, load test results, runbook, post-mortem, progress checklist, evidence |
| `client_memo.md`, `improvement.md` | the memo to Nana; the improvement beyond the brief |

## Security

Passwords live only in `.env`, which `.gitignore` excludes. Code reads `PGHOST`/`PGUSER`/`PGPASSWORD` from the environment (psycopg picks them up). Nothing passes a password through Spark configuration, a URL, a log or a report. Before every commit: `git grep -i -n -E "password\s*[=:]\s*\S"` (expected hits: only the `${...}` references in the shipped `docker-compose.yml`).
