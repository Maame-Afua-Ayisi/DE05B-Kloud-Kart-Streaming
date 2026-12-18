# ADR-005: Alert by email when the oldest unloaded file is over 30 s old for two checks in a row, from a monitor that runs outside the job

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Pipeline engineer (author of this repo)

## Context

Nana wants to hear from the system, not from a shopper, when the numbers stop being fresh. The bar is **30 seconds from a file landing to its rows being queryable**. Things that matter:
- **Measured normal behaviour** (latency_report.md):
  - normal feed: p50 6.3 s, p95 10.9 s, worst 23.2 s
  - flash sale: p50 4.4 s, p95 7.6 s, worst 12.4 s
  - 0 files over 30 s in either.
- **The commonest failure stops the alerter too.** If the job dies, an alert inside the job dies with it.
- **A quiet feed is not stale.** If the storefront stops sending files there is nothing to be fresh about; a "stale" alert would send the on-call person to the wrong place.
- **No spamming.** "An alert that fires every minute of a flash sale is as useless as none."
- **The channel.** The lab offers a local mail catcher (Mailpit) as the channel a person would see.

## Decision

A separate process, `jobs/alerts/freshness_alert.py`, runs in its **own container**, started by `scripts/start_freshness_alert.sh` as a plain `docker run` of the same image on the project network, with `--restart unless-stopped`. It keeps working if the job, or the whole Spark container, dies.

**Rehearsal finding (2026-12-18):** the first version started the monitor with `docker compose run … spark`, which made it a one-off container of the `spark` service. Killing that service in a rehearsal (`docker compose kill spark`, 09:56 UTC) **killed the monitor too**, so no alert was sent. Changed to `docker run` with its own compose labels. In the re-run, the container was killed at 10:03:35, the monitor stayed up, and it emailed FIRING at 10:04:20 and RESOLVED at 10:04:50 ([evidence](../../evidence/drill1_container_20261218T100330Z/)).

**Every 15 s** it computes:

> **freshness = max( age of the oldest file in `landing/` that is not yet in `file_ingest_log`, the worst landed→committed time of files committed since the last check )**

| Setting | Value | Why |
|---|---|---|
| Threshold | **30 s** | It's Nana's bar, and it sits above the measured p95 (10.9 s normal, 7.6 s flash sale) and the worst file (23.2 s). |
| Interval | **15 s** | Half the threshold: a breach is seen at most 15 s after it starts. The check is one folder listing and two indexed queries. |
| Fire after | **2 consecutive breaches** | A single slow batch doesn't page anyone. Worst-case detection: first breach at 30 s + up to 15 s to the next check + 15 s = **about 60 s after a file lands**, while it's still unloaded. |
| Reminder | **At most every 15 min** while still firing | One email per incident plus a reminder, never one a minute. |
| Resolve after | **2 consecutive healthy checks** | One `RESOLVED` email with the duration and worst lag. No flapping on a borderline value. |
| Quiet feed | **No staleness alert** | When nothing is pending and nothing new arrives, freshness is 0. After 10 min with no new file, one separate `FEED QUIET` notice goes out, then `FEED RESUMED`. |
| Database unreachable | **Counts as a breach** | Freshness can't be proven, so it isn't assumed. |

**Who acts:** the on-call data engineer.
**First step:** `bash scripts/status.sh`, then the runbook's *Freshness alert fired* checklist (`docs/runbook.md` §4). The email body says both.

## Alternatives considered

### Alternative A: Alert from inside the streaming job (for example, when a batch's latency exceeds 30 s)

- **How it would work:** `foreachBatch` sends an email when the batch it just committed was slow.
- **Why it is attractive:** No extra process, and the exact numbers are at hand.
- **Why rejected:** A dead or hung job sends nothing, and that's the most likely failure (Drill 1).

### Alternative B: "Time since the last committed batch" > 30 s

- **How it would work:** Compare `now()` with `max(committed_at)` in the ledger.
- **Why it is attractive:** One query; no folder listing.
- **Why rejected:** It fires on every quiet period (no files means no batches) and stays silent on a job that keeps committing tiny batches while a backlog builds. Oldest-pending-file age measures what Nana cares about: how old the newest unanswered data is.

### Alternative C: Fire on the first breach, re-alert every check

- **How it would work:** No hysteresis.
- **Why it is attractive:** Fastest possible detection.
- **Why rejected:** One slow batch (a JVM pause, a large late batch) would page someone, and a 2-hour flash sale at the limit would send 480 emails. Two checks cost at most 15 s of detection time.

### Alternative D: A log-based alert or a webhook

- **How it would work:** Grep the job log for errors, or POST to a webhook container.
- **Why it is attractive:** Also allowed by the brief.
- **Why rejected:** A log alert has Alternative A's blind spot. A webhook needs another container and a receiver nobody watches. Email reaches a person, and Mailpit stands in for a real mail server.

## Consequences

- **What this buys:**
  - The alert works with the job dead, stuck or slow.
  - At most one email per incident, plus 15-minute reminders and one RESOLVED.
  - A quiet feed is reported as what it is.
  - **Demonstrated on a real run:** fired 45 s after the job stopped, resolved 72 s after restart, one email each (*What this survives*).
- **What this costs:**
  - **One more small container to keep running.** If the monitor itself dies, nothing alerts. Mitigation: `status.sh` lists it, and the runbook start sequence includes it.
  - **The folder listing grows with unprocessed files only,** because processed files are archived out of `landing/`.
- **What it costs the client if I am wrong:**
  - If 2 × 15 s hysteresis is too slow for a promotion, Nana hears about staleness about 1 minute after it starts rather than 30 s.
  - If the threshold were set below normal peaks, people would learn to ignore the emails. Measured worst files: normal 23.2 s, flash sale 12.4 s (latency_report.md). That leaves 7 s of headroom on the worst normal file, and 2 consecutive breaches are needed to fire.
- **What would make me revisit this:**
  - Flash-sale p95 approaching 30 s, at which point the threshold would fire on healthy behaviour.
  - A real paging channel replacing Mailpit.
  - A monitor-of-the-monitor requirement.

## What this survives

| Scenario | What happened | Evidence |
|---|---|---|
| 20-minute normal runs (11:39–11:59 and 12:04–12:24 UTC) | 0 breaches, 0 emails | monitor log; `evidence/latency_normal20*/` |
| **Job stopped while files kept landing** (deliberate demo, 13:30:17 UTC) | **FIRING** email at **13:31:02**, 45 s after the stop, freshness 47.5 s, 16 files waiting. 10 breached checks produced exactly **one** email | [evidence/freshness_demo/](../../evidence/freshness_demo/): `timeline.log`, `monitor.log`, `emails.txt`, `mailpit_messages.json` |
| **Job restarted** per runbook (13:32:20) | **RESOLVED** at **13:33:32** (72 s after the restart: about 10 s JVM start + backlog catch-up + 2 healthy checks). The email reports "stale for 2.5 min, worst lag 160 s". Reconcile afterwards: **13/13 PASS**, nothing lost while the job was down | same |
| **Feed stopped** (13:35:18) | **No** staleness alert. One **FEED QUIET** at 13:37:17 (demo setting `--quiet-after 120`; the default is 600 s) | same |
| Unplanned: the job died at start-up on a configuration error while the generator kept writing (12:02 UTC) | FIRING at 12:03:07 (freshness 59 s, 20 files waiting). It "resolved" at 12:04:07 only because the test reset emptied the folder, which is recorded as such, not as a recovery | [evidence/freshness_unplanned_1202/](../../evidence/freshness_unplanned_1202/) |
| Database down | FIRING with "database unreachable" in the detail | by design; not demonstrated |
| **Tripling, with a flash sale on top** (64.9 events/s) | **Yes, by its inputs; the alert itself was not run under load** (it was stopped during the load test so the resets between steps wouldn't set it off). Each check is one folder listing plus two indexed queries. With the Spark job, processed files are archived out of the folder, so the listing stays small whatever the volume; with the plain ingester (ADR-004) they stay, and the listing grows through the day (20,000 files: 17.8 s on the shared folder, 0.27 s on a Docker volume, [listing_cost.txt](../../evidence/listing_cost.txt)). Delivery stayed under 30 s up to 250 events/s, so at the design peak it should stay quiet, and fire if the job falls behind | [loadtest_results.md](../loadtest_results.md), `evidence/loadtest_monitor_note.txt` |
| **A swap to a queue** | **No, not as it is.** It measures files waiting in the folder; with a queue there are no files. The check would become "age of the oldest message not yet loaded" (the queue's consumer lag, timed). The threshold, the two-checks rule, the reminders and the email stay the same. **Reasoned, not built** | – |
