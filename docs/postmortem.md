# Post-mortem: the scoreboard froze for 7.6 minutes during a scoreboard change (Drill 2 rehearsal)

- **Date of incident:** 2026-12-17, 13:46–13:54 UTC
- **Severity:** Medium. Numbers were late, never wrong.
- **Status:** Resolved. Two follow-ups are still open (see the action table).
- **Blameless:** this document is about what the system allowed to happen, not about who typed what.
- **Note:** this was a rehearsal of Drill 2 on a live feed, not the instructor's drill. When the live drills run, add their timestamps here or write a new post-mortem from them.

## Summary

A new aggregation was being shipped: a 5-minute scoreboard alongside the 1-minute one. The change needs a new checkpoint, so the procedure is:

1. Stop the running version.
2. Archive its checkpoint.
3. Build the new table's history from the stored events.
4. Start the new version.

Steps 1–3 worked in 10 seconds. At step 4 the new version exited within seconds of launch because of an argument it could not read. The deployment script still reported it as started.

For 7.6 minutes no new shopper activity reached either scoreboard. Files kept arriving and waited safely in the landing folder. The freshness alert fired 57 seconds after the last update. Once the start script was fixed and the new version started, it caught up on all 43 waiting files in one pass. A full reconciliation against the feed then passed 17 of 17 checks: nothing lost, nothing counted twice, and the old and new scoreboards agree.

## Timeline (UTC, 2026-12-17)

| Time | What happened | Source |
|---|---|---|
| 13:46:06.4 | Last batch (62) committed by the old version. **The scoreboards stop moving after this.** | `steps.log`: `last_committed_batch 62` |
| 13:46:07 | The first file that will wait lands (`events_000139_…T134607.csv`). | `reconcile.txt`, pending list |
| 13:46:09.3 | Drill 2 procedure begins: old = stream_v1, new = stream_v2 + `scoreboard_5min:5 minutes:` | `steps.log` step 0 |
| 13:46:14.9 | Old version stopped gracefully. Cut-over recorded: offset 63 was planned but not committed, 3 files in landing, 10,680 events stored. | `steps.log` step 1, `cutover.txt` |
| 13:46:16.1 | Old checkpoint **moved, not deleted**, to `checkpoints/archive/stream_v1_20261217T134609Z` | `steps.log` step 2 |
| 13:46:18.6 | New table `scoreboard_5min` created | `steps.log` step 3 |
| 13:46:19.8 | History rebuilt from stored events: 69 windows in 0.07 s. The new version is launched. | `steps.log` steps 4–5 |
| ~13:46:2x | The new version exits: `unrecognized arguments: minutes:`. The start script split the spec at its space. | Job log, quoted in `steps.log` RECOVERY line (see Caveats) |
| **13:47:03** | **Alert email: "FIRING: shopper numbers stale (55.4 s > 30 s)"** | `alert_emails.txt` |
| 13:48:28.8 | The script prints "stream_v2 started" **even though no job is running**. | `steps.log` step 5 |
| 13:50:52 | Reconciliation: 16/17. Everything stored is exact, but 43 files are older than 60 s and uncommitted. This points at "nothing is consuming", not at bad data. | `reconcile.txt` |
| 13:53:20.7 | Cause found in the job log; start script fixed to keep each argument whole; step 5 re-run by hand. | `steps.log` RECOVERY |
| 13:53:33.6 | New version running (`query_started`). It commits the 43 waiting files. | `steps.log` |
| **13:53:50** | **Reconciliation: PASS 17/17.** 180/180 files committed, 13,730 events, both scoreboards equal a recount from the feed and each other. | `reconcile_after_recovery.txt` |
| 13:54:05 | Monitor restarted with an unrelated fix. **No "resolved" email was ever sent for the 13:47 alert.** | `alert_emails.txt`, monitor log |

Evidence folder: [docs/evidence/drill2_v2_20261217T134609Z/](evidence/drill2_v2_20261217T134609Z/)

## Detection

- **How:** the freshness alert (email to on-call). Reconciliation then confirmed that the problem was "not consuming" rather than "consuming wrongly".
- **Time to detect:** 57 s from the last scoreboard update (13:46:06 → 13:47:03). The alert is designed to fire after two checks, 15 s apart, both finding numbers over 30 s stale. So 45–75 s is the expected range.
- **Time to diagnose:** about 6 minutes after the alert (13:47:03 → 13:53:20).
- **Time to recover:** about 30 s after diagnosis (13:53:20 → the catch-up commit before 13:53:50).
- The deployment script itself did **not** detect the failure: it reported success at 13:48:28.

## Effect on Nana's numbers

| | Value |
|---|---|
| Scoreboard frozen | 13:46:06 → ~13:53:40, **about 7.6 minutes** |
| Events that arrived late to the scoreboard | 3,050 (10,680 → 13,730) |
| …of which purchases | 85, worth GHS 174,459.22 (309 → 394 purchases; GHS 726,390.25 → 900,849.47) |
| Events lost | **0** |
| Events counted twice | **0** |
| Scoreboard windows wrong after recovery | **0** of 179 (1-minute) and 77 (5-minute) |

Anyone watching during those minutes saw numbers stuck at 13:46. There was no "data is stale" banner on the scoreboard itself; only on-call was told.

## Contributing factors

1. **The start script launched the job and reported success without checking that it stayed up.** The job runs detached, so a crash in its first seconds is visible only in its log file.
2. **The script turned one argument into two.** The new scoreboard's spec contains a space (`5 minutes`). Every earlier test used specs without spaces, so this path had never been exercised.
3. **The procedure stops the old version before proving the new one can start.** Checkpoints are separate, so the old version could have kept running until the new one had committed a batch.
4. **The drill script waited 2 minutes for a start line and then printed "started" whether or not it found one.** It has since been fixed to stop with an error. That check still searches the whole log file, not just lines written after this launch, so an earlier run's start line could fool it. Action 4 covers this.
5. **The alert's state lives only in the monitor's memory.** Restarting it mid-incident dropped the open alert, so on-call never got the "all clear".
6. **A latent issue found while reviewing:** the monitor counted only files committed by the *old* version. After a successful switch it would have reported the new version's work as missing, a false alarm. This was fixed during the incident window.

## What went well

- **No data was at risk.** The old checkpoint was archived, not deleted. Waiting files stayed in landing. The event-ID key and per-batch ledger made the overlap between versions harmless.
- **History for the new scoreboard was rebuilt from stored events in 0.07 s**, and it matched a recount from the feed exactly.
- **The alert fired inside its designed window** and named the symptom in plain words.
- **Reconciliation separated "late" from "wrong" in about 40 s.** The only failing check was the one that should fail, which pointed straight at the cause.
- **Recovery needed only the documented step**, re-running step 5.

## Follow-up actions

| # | Action | Owner | Status |
|---|---|---|---|
| 1 | Start script keeps each argument whole (`printf %q`) and passes nothing when there are no extras | Pipeline engineer | **Done**, 2026-12-17 (commit `d44185d`) |
| 2 | Drill 2 script stops with "5 FAILED" and the last log lines if the new version does not start | Pipeline engineer | **Done**, 2026-12-17 |
| 3 | Monitor and status count a file as loaded if *any* version committed it | Pipeline engineer | **Done**, 2026-12-17 |
| 4 | Start script waits for this launch's own start line (or the process exiting) and exits non-zero with the log tail on failure | Pipeline engineer | Open: scheduled after the load test, which calls this script |
| 5 | Monitor writes its alert state to disk and, on restart, resumes an open alert so it can still send "resolved" | Pipeline engineer | Open |
| 6 | Drill 2 procedure: start the new version on its own checkpoint first, and stop the old one only after the new one commits a batch | Pipeline engineer + reviewer | Open: to be decided. It doubles the writers to the shared tables for a minute, which the event-ID key makes harmless, but it needs a rehearsal. |
| 7 | Runbook: what to do when Drill 2 step 5 fails | On-call lead | **Done**: runbook section 6 |
| 8 | Show a "numbers paused since HH:MM" line on the scoreboard when the freshness check is breached, so viewers know | Pipeline engineer | Open |

## Caveats

- The new version's own crash log for 13:46 was overwritten at about 14:05 by a later test that reused the log file name. The error text above is from the recovery note written at 13:53:20, not from the original log.
- "Frozen until ~13:53:40" is bounded by the restart at 13:53:33.6 and the passing reconciliation at 13:53:50. The exact catch-up commit time was in the overwritten log.
