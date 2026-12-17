# Progress: Module 5B deliverables

Cohort: `cohort_1` · Machine: see [machine.md](machine.md) · Stretch (Kafka): to decide after the core is done

| # | Deliverable | Status | Evidence |
|---|---|---|---|
| 0 | Setup: containers up, `.env` (not committed), `.gitignore` before first commit | done | `docker compose ps`; commit `0cf2c26` |
| 1 | `data_findings.md`: every defect found, quantified, reconciled, ranked | drafted, awaiting review | [evidence/feed_analysis_flash.md](evidence/feed_analysis_flash.md), [evidence/partial_watch.txt](evidence/partial_watch.txt) |
| 2 | Streaming pipeline + SQL (raw, quarantine, ledger, latency, scoreboard) | not started | |
| 3 | ADR-001 write strategy, ADR-002 duplicate safety, ADR-003 late data, `latency_report.md` | not started | |
| 4 | Load test + ADR-004 "Is Spark justified at this volume?" | not started | |
| 5 | Freshness alert + ADR-005, demonstrated firing and clearing | not started | |
| 6 | `runbook.md` + `postmortem.md` (drill rehearsals, `reconcile.py`) | not started | |
| 7 | `memo_to_nana.md` | not started | |
| 8 | One improvement beyond the brief + ADR-006 | not started | |
| S | Stretch: folder → Kafka + ADR-007 | not decided | |

## Open decisions / assumptions logged

- Spark UI on host port 4042 (5A containers hold 4040). See machine.md.
- Same-cohort generator re-runs re-emit identical `event_id`s, so each load-test step and drill rehearsal uses a clean database (see data_findings.md).
