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
bash scripts/start_spark_ingester.sh v1
#    the same thing by hand:
#    docker compose exec spark spark-submit /opt/kloudkart/jobs/ingest/spark_ingester.py --version v1

# 5. the feed
python event_generator.py --cohort <your-cohort> --out ./landing
```

Then:

```bash
bash scripts/status.sh                                   # health at a glance
bash scripts/start_freshness_alert.sh                            # freshness alert -> http://localhost:8025
docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --wait-idle 120   # proof: PASS/FAIL
```

Query the scoreboard (e.g. `docker compose exec db psql -U kloudkart -d kloudkart`; psql uses the container's local socket, so no password is typed):

```sql
SELECT * FROM scoreboard_today_totals;     -- per category: views, cart adds, purchases, units, GHS, cart->purchase
SELECT * FROM scoreboard_today ORDER BY window_start DESC LIMIT 20;   -- 1-minute windows
SELECT * FROM daily_purchases;             -- Finance figure per UTC day, provisional/final
```

**Windows:** the scripts set `MSYS_NO_PATHCONV=1`, because Git Bash otherwise rewrites `/opt/...` arguments into Windows paths. If port 4040 is taken, set `SPARK_UI_PORT` in `.env` (this machine uses 4042).

## Layout

| Path | Role | What |
|---|---|---|
| `jobs/core/` | shared rules | `parsing.py` (cleaning and quarantine rules, in Python and as the Spark mirror), `batch_writer.py` (one transaction per batch), `scoreboard.py` (recompute touched windows) |
| `jobs/ingest/` | the two engines | `spark_ingester.py` (Spark Structured Streaming); `python_ingester.py` (plain Python, **recommended in ADR-004**, start with `scripts/start_python_ingester.sh`) |
| `jobs/alerts/` | watching | `freshness_alert.py` (numbers stale); `conversion_alert.py` (the improvement: carts not converting) |
| `jobs/checks/` | proof | `reconcile.py`: independent check of the database against the files (`--repair`) |
| `jobs/measure/` | measurement | `folder_listing_cost.py`: folder-listing cost (load test report) |
| `sql/` | schema | tables and views, applied in order by `scripts/apply_sql.sh` |
| `scripts/` | operations | start/stop/status, monitor, load test (`load_test.sh`), latency run, drill rehearsals (`drill1_kill_spark_job.sh`, `drill1_kill_python_ingester.sh`, `drill2_ship_scoreboard_change.sh`), improvement demo (`demo_conversion_alert.sh`) |
| `tools/` | analysis | feed analysis, partial-write watcher, stats sampling, scenario simulator |
| `docs/` | all documents | data findings, latency report, load test results, runbook, post-mortem, machine, progress checklist; `client_memo.md` (memo to Nana) and `improvement.md` (improvement beyond the brief) |
| `docs/decisions/` | decisions | ADR-001 to ADR-005 |
| `evidence/` | proof | every run's raw output, linked from the reports |

[jobs/README.md](jobs/README.md) shows how the job files depend on each other.

## Security

Passwords live only in `.env`, which `.gitignore` excludes. Code reads `PGHOST`/`PGUSER`/`PGPASSWORD` from the environment (psycopg picks them up). Nothing passes a password through Spark configuration, a URL, a log or a report. Before every commit: `git grep -i -n -E "password\s*[=:]\s*\S"` (expected hits: only the `${...}` references in the shipped `docker-compose.yml`).
