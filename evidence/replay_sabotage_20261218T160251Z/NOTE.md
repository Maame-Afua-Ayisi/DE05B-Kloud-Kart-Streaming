# Replay and sabotage re-test, 2026-12-18 16:02–16:04 UTC

**Superseded** by `../replay_sabotage_20261219T150053Z/` (13/13 after repair). This run is kept because its 12/13 led to the repair change described at the end.

Driver: `scripts/test_replay_and_sabotage.sh`. Machine: see `docs/machine.md`.
Spark job `stream_v1` running throughout; test tables only.

## Replay (generator's own `--replay`, 30 already-processed files, new names)

`timeline.log` lists only batches 152–153. The script read the starting batch id
after the upload had begun, so the job had already committed batch 151. Read from
`batch_ledger` afterwards:

| batch | files | data rows | inserted | duplicates |
|---|---:|---:|---:|---:|
| 151 | 4 | 240 | 0 | 237 |
| 152 | 18 | 1,354 | 0 | 1,347 |
| 153 | 8 | 635 | 0 | 633 |
| **total** | **30** | **2,229** | **0** | **2,217** |

The other 12 rows were quarantined, as they were the first time. `raw_events` was
47,041 before and after. Reconcile after the replay: 13/13 PASS
(`2_reconcile_after_replay.txt`). The script now reads the starting batch id
before the upload.

## Sabotage

- What was done: 5 raw events deleted and +3 purchases on one window
  (Groceries, 15:01 UTC).
- Reconcile: 7/13 PASS, 6 FAIL (`4_reconcile_sabotaged.txt`).
- `--repair` re-inserted the 5 events and the scoreboard window was restored
  (`5_reconcile_repair.txt`).

Final reconcile: 12/13 (`6_reconcile_final.txt`). The remaining FAIL is the
ledger check ("rows the job wrote == sum(inserted) in its ledger, no out-of-band
change"). Repaired rows carry a negative batch id, so the 5 deleted job rows now
count as repair rows (job 47,036 + repair 5 = ledger 47,041). The check keeps
recording that something outside the pipeline changed the table.

Fix (2026-12-19): `reconcile.py --repair` now puts a deleted row the job had written back under that file's original batch, and a row the job never wrote under batch -1. Each reconcile prints the `repair_log` count. `scripts/reset_test_env.sh` now also clears `repair_log`.
