# Kloud Kart: live shopper events (Module 5B)

A Spark Structured Streaming job that picks up the storefront's CSV micro-batches as they land and makes them queryable in PostgreSQL. It is duplicate-safe for raw events and for the per-category scoreboard, quarantines malformed rows, has a freshness alert, and comes with a plain-Python reconciler that proves the numbers against the files.

## Reproduce end to end

Needs Docker (Desktop) and Python 3 on the host. On Windows, also Git for Windows: the scripts run in **Git Bash**, and `run_all.py` finds it by itself. Host Python needs no packages: see `requirements.txt` (the pipeline's one dependency, psycopg, is pinned in `spark/Dockerfile`).

```bash
# 1. credentials: copy the template and fill in the two passwords yourself (never commit .env)
cp .env.example .env

# 2. everything, in order: containers -> wait for the database -> schema -> Spark ingester -> freshness alert -> dashboard -> status
python run_all.py up                    # add --engine python for the plain Python ingester (ADR-004)

# 3. the feed
python event_generator.py --cohort <your-cohort> --out ./landing

# 4. proof: every event, quarantined line and scoreboard window checked against the files
MSYS_NO_PATHCONV=1 docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --wait-idle 120   # Git Bash; in PowerShell drop the prefix
```

Afterwards: `python run_all.py status` (health at a glance), `python run_all.py down` (stop the ingester, the alert and the dashboard; data kept), `python run_all.py down --containers` (stop the containers too; volumes kept). Freshness alerts arrive at http://localhost:8025. Live dashboard (read-only, this machine only): http://localhost:8050.

**What `run_all.py up` runs, step by step** (each step works on its own, for example to recover a single piece; runbook section 2):

```bash
docker compose up -d --build                 # containers: PostgreSQL + Spark 4.1.3 (2 CPUs, 4 GB)
bash scripts/apply_sql.sh                    # schema: every table and view, safe to repeat
bash scripts/start_spark_ingester.sh v1      # the streaming job, detached; waits until it has really started
#    the same by hand: MSYS_NO_PATHCONV=1 docker compose exec spark spark-submit /opt/kloudkart/jobs/ingest/spark_ingester.py --version v1
bash scripts/start_freshness_alert.sh        # freshness alert in its own container + Mailpit
bash scripts/start_dashboard.sh              # read-only dashboard on http://localhost:8050 (127.0.0.1 only)
bash scripts/status.sh                       # health at a glance
```

Query the scoreboard (e.g. `docker compose exec db psql -U kloudkart -d kloudkart`; psql uses the container's local socket, so no password is typed):

```sql
SELECT * FROM scoreboard_today_totals;     -- per category: views, cart adds, purchases, units, GHS, cart->purchase
SELECT * FROM scoreboard_today ORDER BY window_start DESC LIMIT 20;   -- 1-minute windows
SELECT * FROM daily_purchases;             -- Finance figure per UTC day, provisional/final
```

**Windows:** Git Bash rewrites arguments starting with `/` (such as `/opt/...`) into Windows paths, so a hand-typed `docker compose exec … /opt/...` command fails with "file not found". The scripts and `run_all.py` set `MSYS_NO_PATHCONV=1` for you; for commands you type, use the prefix shown above or run `export MSYS_NO_PATHCONV=1` once per terminal. PowerShell doesn't need it. If port 4040 is taken, set `SPARK_UI_PORT` in `.env` (this machine uses 4042).

## Layout

| Path | Role | What |
|---|---|---|
| `run_all.py` | start here | brings everything up / down in order, or reports status (`up`, `down`, `status`) |
| `jobs/core/` | shared rules | `parsing.py` (cleaning and quarantine rules, in Python and as the Spark mirror), `batch_writer.py` (one transaction per batch), `scoreboard.py` (recompute touched windows) |
| `jobs/ingest/` | the two engines | `spark_ingester.py` (Spark Structured Streaming); `python_ingester.py` (plain Python, **recommended in ADR-004**, start with `scripts/start_python_ingester.sh`) |
| `jobs/alerts/` | watching | `freshness_alert.py` (numbers stale); `conversion_alert.py` (the improvement: carts not converting) |
| `jobs/dashboard/` | showing | `scoreboard_dashboard.py` + `dashboard.html`: read-only live page (today's totals, how far behind, per-file delay, purchases per minute, recent alert emails) |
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

Passwords live only in `.env`, which `.gitignore` excludes. Code reads `PGHOST`/`PGUSER`/`PGPASSWORD` from the environment (psycopg picks them up). Nothing passes a password through Spark configuration, a URL, a log or a report. Before every commit: `git grep -i -n -E "password\s*[=:]\s*\S"` (expected hits: only the `${...}` references in the shipped `docker-compose.yml`). On 2026-12-18 the whole git history (every commit's files and every commit message) was also scanned for the real `.env` values: none found.
