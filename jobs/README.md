# jobs/: what each file does

Everything here is mounted into the spark container at `/opt/kloudkart/jobs`.

| Folder | Role | Files | Imports |
|---|---|---|---|
| `core/` | **Core rules.** One copy of the parsing rules and the write path, so every engine and every check agrees. | `parsing.py`, `batch_writer.py`, `scoreboard.py` | each other only |
| `ingest/` | **Engines.** Read new files and write them with `core/`. Run one at a time. | `spark_ingester.py` (Spark), `python_ingester.py` (plain Python, ADR-004) | `core/` |
| `alerts/` | **Watchers.** Separate processes that only read the database and send email. | `freshness_alert.py`, `conversion_alert.py` | nothing from here |
| `dashboard/` | **Showing.** A read-only web page over the scoreboard views and the alert inbox. | `scoreboard_dashboard.py`, `dashboard.html` | nothing from here |
| `checks/` | **Proof.** Recomputes the expected state from the files on disk and compares it with the database. | `reconcile.py` | `core/` |
| `measure/` | **Measurement.** One-off timing scripts used in the reports. | `folder_listing_cost.py` | nothing from here |

Who imports what:
- `ingest/spark_ingester.py`, `ingest/python_ingester.py` → `core/parsing.py`, `core/scoreboard.py`, `core/batch_writer.py`
- `checks/reconcile.py` → `core/parsing.py`, `core/scoreboard.py`
- `core/batch_writer.py` → `core/scoreboard.py`
- `tools/analyse_feed.py`, `tools/revenue_impact.py`, `tools/simulate_stalled_promo.py` → `core/parsing.py`

Entry points put `jobs/core` on `sys.path` themselves, so run them by path, for example
`docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py`.
