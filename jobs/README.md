# jobs/: what each file does

Everything here is mounted into the spark container at `/opt/kloudkart/jobs`.

| Folder | Role | Files | Imports |
|---|---|---|---|
| `common/` | **Shared rules.** One copy of the parsing rules and the write path, so every engine and every check agrees. | `parsing.py`, `pg_writer.py`, `scoreboard.py` | each other only |
| `ingest/` | **Engines.** Read new files and write them with `common/`. Run one at a time. | `stream_job.py` (Spark), `simple_ingester.py` (plain Python, ADR-004) | `common/` |
| `alerts/` | **Watchers.** Separate processes that only read the database and send email. | `freshness_monitor.py`, `conversion_watch.py` | nothing from here |
| `checks/` | **Proof.** Recomputes the expected state from the files on disk and compares it with the database. | `reconcile.py` | `common/` |
| `measure/` | **Measurement.** One-off timing scripts used in the reports. | `listing_cost.py` | nothing from here |

Who imports what:
- `ingest/stream_job.py`, `ingest/simple_ingester.py` → `common/parsing.py`, `common/scoreboard.py`, `common/pg_writer.py`
- `checks/reconcile.py` → `common/parsing.py`, `common/scoreboard.py`
- `common/pg_writer.py` → `common/scoreboard.py`
- `tools/analyse_feed.py`, `tools/revenue_impact.py`, `tools/promo_scenario.py` → `common/parsing.py`

Entry points put `jobs/common` on `sys.path` themselves, so run them by path, for example
`docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py`.
