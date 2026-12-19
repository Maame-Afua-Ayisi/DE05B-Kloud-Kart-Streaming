# Kloud Kart: live shopper events (Module 5B)

The storefront drops shopper events as CSV micro-batches into a folder every few seconds. This project loads them into PostgreSQL as they land, so the per-category scoreboard (views, cart adds, purchases, revenue) is **queryable within 30 seconds**. The feed is messy, but the scoreboard **never double-counts**. And a reconciler re-reads every file to **prove** the numbers.

Two ingesters share one set of rules. The Spark Structured Streaming job is the brief's design. A plain Python ingester is what [ADR-004](docs/decisions/ADR-004-is-spark-justified-at-this-volume.md) recommends at this volume.

## Results at a glance

Measured on an i7-1165G7 laptop, with the Spark container pinned to 2 CPUs / 4 GB ([machine](docs/machine.md)). Every number links to its report, and each report links to the raw evidence.

| Question | Answer | Where |
|---|---|---|
| Is the scoreboard fresh within 30 s? | Normal feed, 20 min: p95 **10.9 s**, worst file 23.2 s, 0 of 399 files over 30 s. Flash sale: p95 7.6 s. | [latency report](docs/latency_report.md) |
| Can it be trusted? | Duplicates, re-uploads, pesewa prices, spelling variants and broken rows are all handled. Reconcile passes **13/13** after every latency run and load-test step. | [data findings](docs/data_findings.md), [ADR-002](docs/decisions/ADR-002-duplicate-safety-raw-and-scoreboard.md) |
| What happens on a re-upload? | 30 files replayed (2,406 rows) inserted **0** rows. A sabotaged database was caught (6 failures) and repaired back to 13/13. | [evidence](evidence/replay_sabotage_20261219T150053Z/NOTE.md) |
| How much load can it take? | The design peak (tripled flash sale) is 64.9 events/s. Last rate that met 30 s: Spark on the shared folder 250/s, Spark on a Docker volume 500/s, plain Python 1,000/s (about 15× the peak). | [load test](docs/loadtest_results.md) |
| Is Spark justified? | No, at this volume. The plain Python ingester meets the bar with more headroom on less machine. Spark stays as the measured fallback. | [ADR-004](docs/decisions/ADR-004-is-spark-justified-at-this-volume.md) |
| Who notices when it stalls? | A monitor in its own container emails after two stale checks. It fired 45 s after the job was stopped, then sent "resolved" after the restart. | [ADR-005](docs/decisions/ADR-005-freshness-alert.md) |
| Does it survive the drills? | Job killed mid-batch, killed mid-write, whole container killed: each rehearsal reconciled 13/13. Scoreboard changed live (Drill 2): 17/17, with both scoreboards checked. | [runbook](docs/runbook.md), [post-mortem](docs/postmortem.md) |

The feed has 13 real defects. The worst three, if left unhandled: duplicates add **+51%** purchases, pesewa prices add **+170%** revenue, and an exact match on `purchase` misses **46.5%** of purchases ([data findings](docs/data_findings.md)).

## How it works

```
event_generator.py ──CSV every few s──▶ landing/
                                           │
                 ┌─────────────────────────┴───────────────────────┐
                 ▼                                                 ▼
   Spark ingester (stream_v1)                      plain Python ingester (ADR-004)
                 └──────────── same rules: jobs/core/ ─────────────┘
                     one transaction per batch, ON CONFLICT (event_id)
                                           ▼
   PostgreSQL: raw_events · quarantine · batch_ledger · file_ingest_log · scoreboard_minute
                                           │
       ┌──────────────────────┬────────────┴───────────┬──────────────────────┐
       ▼                      ▼                        ▼                      ▼
   SQL views           dashboard :8050         freshness alert          reconcile.py
 (scoreboard_today_     (read-only)           (own container,        (re-reads every file,
  totals, …)                                   email → Mailpit)       checks 13 things)
```

- **No double counting:** `event_id` is the primary key across all history, and each window of the scoreboard is recomputed from raw events, not incremented ([ADR-001](docs/decisions/ADR-001-postgres-write-strategy.md), [ADR-002](docs/decisions/ADR-002-duplicate-safety-raw-and-scoreboard.md)).
- **Late events:** accepted at any lateness. They correct their own minute when they arrive, and a day is called final at D+2 07:00 UTC ([ADR-003](docs/decisions/ADR-003-late-data.md)).
- **Bad rows:** kept in `quarantine` with a reason; never dropped silently.

## Reproduce from a fresh clone

You need Docker Desktop and Python 3. On Windows, you also need Git for Windows, because the scripts run in **Git Bash**. Host Python needs no packages ([requirements.txt](requirements.txt)). The pipeline's one dependency, psycopg, is pinned in `spark/Dockerfile`.

```bash
export MSYS_NO_PATHCONV=1                    # Git Bash only: keeps /opt/... paths intact (see Windows notes)

cp .env.example .env                         # 1. type in the two passwords yourself; .env is never committed
docker compose up -d --build                 # 2. PostgreSQL + Spark 4.1.3 (2 CPUs, 4 GB)
bash scripts/apply_sql.sh                    # 3. every table and view; safe to repeat
bash scripts/start_spark_ingester.sh v1      # 4. spark-submit of jobs/ingest/spark_ingester.py, detached; waits until it really started
python event_generator.py --cohort <your-cohort> --out ./landing    # 5. the feed

# proof: every event, quarantined line and scoreboard window checked against the files
docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --wait-idle 120
```

Step 4 by hand is `docker compose exec spark spark-submit /opt/kloudkart/jobs/ingest/spark_ingester.py --version v1`. This path was tested from an empty clone and reconciled 13/13 ([evidence](evidence/fresh_clone_test.txt); the start script was then named `start_job.sh`).

**One command instead of steps 2–4,** plus the freshness alert and the dashboard: `python run_all.py up`. Add `--engine python` to run the plain Python ingester that ADR-004 recommends. Then open:
- **Dashboard** (read-only, this machine only): http://localhost:8050
- **Alert inbox:** http://localhost:8025

Query the scoreboard (`docker compose exec db psql -U kloudkart -d kloudkart`; psql uses the container's local socket, so no password is typed):

```sql
SELECT * FROM scoreboard_today_totals;     -- per category: views, cart adds, purchases, units, GHS, cart->purchase
SELECT * FROM scoreboard_today ORDER BY window_start DESC LIMIT 20;   -- 1-minute windows
SELECT * FROM daily_purchases;             -- Finance figure per UTC day, provisional/final
```

## Running it day to day

| To | Run |
|---|---|
| See health at a glance | `python run_all.py status` |
| Stop the ingester, alert and dashboard (data kept) | `python run_all.py down` |
| Also stop the containers (volumes kept) | `python run_all.py down --containers` |
| Find and fix a problem | [runbook](docs/runbook.md): one section per alert and per drill |
| Repair the database from the files | `reconcile.py --repair`: inserts only what the files prove is missing; every repair is logged |
| Start a measured run from empty (**test data only**) | `bash scripts/reset_test_env.sh --yes` |
| Restart one piece | its own script: `scripts/start_spark_ingester.sh v1`, `start_freshness_alert.sh`, `start_dashboard.sh` (runbook section 2) |


**Windows notes:**
- Git Bash rewrites arguments that start with `/` (such as `/opt/...`) into Windows paths. A hand-typed `docker compose exec … /opt/...` then fails with "file not found". The scripts and `run_all.py` set `MSYS_NO_PATHCONV=1` for you. For commands you type, run `export MSYS_NO_PATHCONV=1` once per terminal, as in the first line of the fresh-clone block. PowerShell doesn't need it.
- If port 4040 is taken, set `SPARK_UI_PORT` in `.env` (this machine uses 4042).

## Deliverables

| Brief item | Document |
|---|---|
| 1. Data findings | [docs/data_findings.md](docs/data_findings.md) |
| 2. Streaming pipeline + SQL | [jobs/](jobs/README.md), [sql/](sql/) |
| 3. Write strategy, duplicate safety, late data + latency | [ADR-001](docs/decisions/ADR-001-postgres-write-strategy.md), [ADR-002](docs/decisions/ADR-002-duplicate-safety-raw-and-scoreboard.md), [ADR-003](docs/decisions/ADR-003-late-data.md), [latency report](docs/latency_report.md) |
| 4. Load test + "Is Spark justified?" | [load test results](docs/loadtest_results.md), [ADR-004](docs/decisions/ADR-004-is-spark-justified-at-this-volume.md) |
| 5. Freshness alert | [ADR-005](docs/decisions/ADR-005-freshness-alert.md), [evidence](evidence/freshness_demo/) |
| 6. Runbook + post-mortem | [runbook](docs/runbook.md), [post-mortem](docs/postmortem.md) |
| 7. Memo to Nana | [docs/client_memo.md](docs/client_memo.md) |
| 8. One improvement beyond the brief | [docs/improvement.md](docs/improvement.md): an alert when cart adds stop turning into purchases |
| Progress checklist | [docs/progress.md](docs/progress.md) |

## What's in the repo

```
run_all.py              one command: up / down / status, in the right order
event_generator.py      the storefront feed simulator (shipped with the lab, unchanged)
jobs/
  core/                 the rules both engines share
    parsing.py            cleaning and quarantine rules, in Python and as the Spark mirror
    batch_writer.py       one PostgreSQL transaction per batch
    scoreboard.py         recompute only the windows a batch touched
  ingest/
    spark_ingester.py     Spark Structured Streaming (the brief's design)
    python_ingester.py    plain Python, 5 s poll (recommended in ADR-004)
  alerts/
    freshness_alert.py    emails when the numbers go stale
    conversion_alert.py   the improvement: emails when cart adds stop turning into purchases
  dashboard/            read-only live page on :8050
  checks/reconcile.py   independent proof: database vs files; --repair
  measure/              folder-listing cost (load test)
sql/                    001 schema, 002 views, 003 promotions
scripts/                start / stop / status, load test, latency run, drills, demos, reset
tools/                  feed analysis, schema inspection, revenue impact, latency summaries
docs/                   every report; ADRs in docs/decisions/
evidence/               raw output of every run, linked from the reports
```

[jobs/README.md](jobs/README.md) shows how the job files depend on each other.

## Security

- **Where the passwords live:** only in `.env`, which `.gitignore` excludes.
- **How code reads them:** from the environment (`PGHOST`/`PGUSER`/`PGPASSWORD`), which psycopg picks up. Nothing passes a password through Spark configuration, a URL, a log or a report.
- **Check before every commit:** `git grep -i -n -E "password\s*[=:]\s*\S"`. The expected hits are only the `${...}` references in `docker-compose.yml` and the variable assignment in `scripts/env_lib.sh`, none with a value.
- **History scan:** on 2026-12-18, every commit's files and every commit message were also scanned for the real `.env` values. None were found.
