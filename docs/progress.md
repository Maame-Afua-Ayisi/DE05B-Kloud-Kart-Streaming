# Progress: Module 5B deliverables

Cohort: `cohort_1` · Machine: see [machine.md](machine.md) · Stretch (Kafka): to decide after the core is done

| # | Deliverable | Status | Evidence |
|---|---|---|---|
| 0 | Setup: containers up, `.env` (not committed), `.gitignore` before first commit | done | `docker compose ps`; commit `115b5fc` |
| 1 | `data_findings.md`: every defect found, quantified, reconciled, ranked | done (house template); schema inspection added 2026-12-18, column by column from the raw text; every finding categorised (7 categories) ([evidence/schema_inspection.md](../evidence/schema_inspection.md)) | [evidence/feed_analysis_flash.md](../evidence/feed_analysis_flash.md), [evidence/partial_watch.txt](../evidence/partial_watch.txt) |
| 2 | Streaming pipeline + SQL (raw, quarantine, ledger, latency, scoreboard) | done; fresh-clone README test 13/13 ([evidence/fresh_clone_test.txt](../evidence/fresh_clone_test.txt)); reconcile 13/13 PASS on live runs, replay inserts 0 | `jobs/ingest/spark_ingester.py`, `sql/`, [evidence/latency_normal20_noarchive/reconcile.txt](../evidence/latency_normal20_noarchive/reconcile.txt) |
| 3 | `docs/decisions/` ADR-001 write strategy, ADR-002 duplicate safety, ADR-003 late data, `latency_report.md` | done: normal 20 min p95 10.94 s (max 23.24, 0 files over 30 s); flash 10 min p95 7.56 s | [latency_report.md](latency_report.md), [evidence/latency_normal20/summary.txt](../evidence/latency_normal20/summary.txt) |
| 4 | Load test + ADR-004 "Is Spark justified at this volume?" | done (2026-12-18: plain ingester now archives processed files, so its folder listing no longer grows all day; re-tested 1,000 events/s p95 9.7 s, 13/13; [evidence](../evidence/loadtest_simple_archive/NOTE.md)): Spark holds 30 s to 250 ev/s (shared folder) / 500 (volume); plain ingester to 1,000 ev/s; design peak 64.9 ev/s. Verdict: Spark not justified; plain ingester recommended, Drill 1 rehearsed on it twice (13/13) | [loadtest_results.md](loadtest_results.md), [ADR-004](decisions/ADR-004-is-spark-justified-at-this-volume.md) |
| 5 | Freshness alert + ADR-005, demonstrated firing and clearing | done: demo fired 45 s after the job stopped and resolved after restart; feed-quiet notice separate | [evidence/freshness_demo/](../evidence/freshness_demo/), `docs/decisions/ADR-005-freshness-alert.md`, `jobs/alerts/freshness_alert.py` |
| 6 | `runbook.md` + `postmortem.md` (drill rehearsals, `reconcile.py`) | rehearsed, full re-run 2026-12-18 after all fixes (`scripts/rehearse_all_drills.sh`): Drill 1 mid-write 13/13, mid-batch 13/13, whole container killed 13/13 (alert fired 45 s after the kill, resolved); Drill 2 window change 17/17 and city breakdown 17/17; plain ingester Drill 1 x2 13/13. **Live drills by the instructor still to come.** | [runbook.md](runbook.md), [postmortem.md](postmortem.md), [../evidence/rehearsals_all_20261218T093851Z/](../evidence/rehearsals_all_20261218T093851Z/), [../evidence/drill1_container_20261218T100330Z/](../evidence/drill1_container_20261218T100330Z/) |
| 7 | `docs/client_memo.md` (memo to Nana) | done: one page (rendered to A4, 11 pt: 1 page, 462 words), no tool names (checked by scan), re-upload yes/no, right-size answer, could-not-verify list | [client_memo.md](client_memo.md) |
| 8 | One improvement beyond the brief: `docs/improvement.md` + the thing built | done: conversion watch fired 2 min 55 s after a simulated stall, resolved after recovery, 0 false alarms, reconcile 13/13 | [improvement.md](improvement.md), [evidence/improvement_demo/](../evidence/improvement_demo/) |
| S | Stretch: folder → Kafka + ADR-007 | not decided | |
| + | Extra (not in the brief): live read-only dashboard, `jobs/dashboard/`, http://localhost:8050 (started by `run_all.py up`) | done: shows fresh, stale (81 s, 27 files waiting, FIRING email listed) and catch-up on a deliberate 96 s stop; reconcile 13/13 | [../evidence/dashboard_demo/NOTE.md](../evidence/dashboard_demo/NOTE.md) |

## Open decisions / assumptions logged

- Spark UI on host port 4042 (5A containers hold 4040). See machine.md.
- Same-cohort generator re-runs re-emit identical `event_id`s, so each load-test step and drill rehearsal uses a clean database (see data_findings.md).
- House templates (`templates.md`, supplied 2026-12-17) govern every markdown deliverable: ADRs in `docs/decisions/ADR-00N-slug.md`, memo in `docs/client_memo.md`, improvement in `docs/improvement.md`. Brief-named files (`data_findings.md`, `latency_report.md`, `runbook.md`, `postmortem.md`) keep their names.
