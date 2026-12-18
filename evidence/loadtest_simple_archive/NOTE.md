# Plain ingester with archiving, 1,000 events/s (shared Windows folder, 5 s poll)

Machine: [docs/machine.md](../../docs/machine.md). Command: `ENGINE=simple TAG_SUFFIX=archive STEP_MIN=3 bash scripts/load_test.sh 1000`.

| Run (UTC, 2026-12-18) | Archive | p95 all / steady | Worst | Files over 30 s | Reconcile |
|---|---|---|---|---|---|
| Before archiving (evidence/loadtest_simple/1000, 2026-12-17) | none: files stay in landing | 12.3 s | 15.8 s | 0 | 13/13 |
| 13:53, first archiving version | `checkpoints/landing_archive` (other mount: copy + delete) | 220.4 / 225.1 s | 231.0 s | 1,702 of 2,231 | 13/13 |
| **14:16, fixed** | **`landing/_archive` (same mount: rename)** | **9.68 / 10.35 s** | **12.30 s** | **0 of 2,232** | **13/13** |

**The 13:53 run's raw files were deleted by mistake** before this re-run (the folder was cleared so the fixed run could use the same name). Its figures above are copied from its summary row as printed at the time:
`simple,1000,999,3,2231,179955,87.36,220.41,231.02,1702,956,154,8,13,126MiB,113,PASS (13/13 checks),...,1475,170.33,225.06,231.02`
and from its ingester log, read before deletion: batches of 289, 634 and 956 files took 50.4 s, 182.0 s and 99.1 s, about 0.2-0.3 s per file, almost all of it the cross-mount move.

Why: `landing/` and `checkpoints/` are separate bind mounts, so a move between them is a copy and a delete. Measured in isolation (200 files of 9 KB, inside the spark container): rename within the landing mount 7.7 ms/file; copy + delete to the checkpoints mount 41.4 ms/file. Under load, competing with the generator's writes, the copy cost grew to about 0.25 s/file, more than the feed's 12 files/s allow.

Spark ignores `landing/_archive` (folders starting with `_`): checked 14:04, 3 files in `landing/`, 3 in `landing/_archive`, the Spark job loaded exactly the 3 in `landing/`, no errors.
