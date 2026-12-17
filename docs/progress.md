# Progress: Module 5B deliverables

Cohort: `cohort_1` · Machine: see [machine.md](machine.md) · Stretch (Kafka): to decide after the core is done

| # | Deliverable | Status | Evidence |
|---|---|---|---|
| 0 | Setup: containers up, `.env` (not committed), `.gitignore` before first commit | done | `docker compose ps`; commit `0cf2c26` |
| 1 | `data_findings.md`: every defect found, quantified, reconciled, ranked | done (house template) | [evidence/feed_analysis_flash.md](evidence/feed_analysis_flash.md), [evidence/partial_watch.txt](evidence/partial_watch.txt) |
| 2 | Streaming pipeline + SQL (raw, quarantine, ledger, latency, scoreboard) | done; reconcile 13/13 PASS on live runs, replay inserts 0 | `jobs/stream_job.py`, `sql/`, [evidence/latency_normal20_noarchive/reconcile.txt](evidence/latency_normal20_noarchive/reconcile.txt) |
| 3 | `decisions/` ADR-001 write strategy, ADR-002 duplicate safety, ADR-003 late data, `latency_report.md` | ADRs drafted; 20-min run #1 p95 13.8 s; final run (archive on) in progress; flash run next | `decisions/`, [evidence/latency_normal20_noarchive/summary.txt](evidence/latency_normal20_noarchive/summary.txt) |
| 4 | Load test + ADR-004 "Is Spark justified at this volume?" | tooling ready (`scripts/loadtest.sh`, `jobs/simple_ingester.py`); volumes translated | [evidence/volume_translation.txt](evidence/volume_translation.txt) |
| 5 | Freshness alert + ADR-005, demonstrated firing and clearing | monitor built, 0 false alarms over a 20-min run; ADR drafted; demo pending | `jobs/freshness_monitor.py`, `decisions/ADR-005-freshness-alert.md` |
| 6 | `runbook.md` + `postmortem.md` (drill rehearsals, `reconcile.py`) | runbook drafted; reconcile + sabotage test done; drill scripts ready, rehearsals pending | `docs/runbook.md`, `scripts/drill1_rehearse.sh`, `scripts/drill2_ship.sh` |
| 7 | `client_memo.md` (memo to Nana) | not started | |
| 8 | One improvement beyond the brief: `improvement.md` + the thing built | built (`jobs/conversion_watch.py` + `tools/promo_scenario.py`); demo pending | |
| S | Stretch: folder → Kafka + ADR-007 | not decided | |

## Open decisions / assumptions logged

- Spark UI on host port 4042 (5A containers hold 4040). See machine.md.
- Same-cohort generator re-runs re-emit identical `event_id`s, so each load-test step and drill rehearsal uses a clean database (see data_findings.md).
- House templates (`templates.md`, supplied 2026-12-17) govern every markdown deliverable: ADRs in `decisions/ADR-00N-slug.md`, memo in `client_memo.md`, improvement in `improvement.md`. Brief-named files (`data_findings.md`, `latency_report.md`, `runbook.md`, `postmortem.md`) keep their names.
