# Replay and sabotage test, 2026-12-19 15:00–15:08 UTC

Driver: `scripts/test_replay_and_sabotage.sh`. Machine: see `docs/machine.md`.
The test started from a reset (`scripts/reset_test_env.sh --yes`, plus `repair_log`
cleared) and a 70-batch feed (`event_generator.py --cohort cohort_1 --max-batches 70`).
Spark job `stream_v1` was running throughout.

## Replay: the generator's own `--replay` re-sends 30 already-processed files under new names

| batch | files | data rows | inserted | duplicates |
|---|---:|---:|---:|---:|
| 9 | 9 | 659 | 0 | 656 |
| 10 | 21 | 1,747 | 0 | 1,736 |
| **total** | **30** | **2,406** | **0** | **2,392** |

The other 14 rows were quarantined, as they were the first time. `raw_events` was
5,524 before and after. Reconcile: 13/13 before (`0_…`) and after the replay (`2_…`).

## Sabotage, then repair

- 5 raw events deleted (`3_deleted_event_ids.txt`), and +3 purchases put on one
  scoreboard window (Appliances, 15:00 UTC).
- Reconcile: **7/13**, with 6 FAILs (`4_reconcile_sabotaged.txt`): events missing,
  event count, window recount, scoreboard totals vs feed, scoreboard vs raw, and the
  ledger check.
- `--repair`: 5 events re-inserted under the batches that originally wrote them,
  and the window rebuilt (`5_reconcile_repair.txt`).
- Final reconcile: **13/13** (`6_reconcile_final.txt`), with "repairs on record: 1
  (5 events re-inserted)".
