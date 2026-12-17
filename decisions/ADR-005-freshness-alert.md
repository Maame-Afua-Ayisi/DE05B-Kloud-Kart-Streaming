# ADR-005: Alert by email when the oldest unloaded file is over 30 s old for two checks in a row, from a monitor that runs outside the job

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Pipeline engineer (author of this repo)

## Context

Nana wants to hear from the system, not from a shopper, when the numbers stop being fresh. The bar is **30 seconds from a file landing to its rows being queryable**. Things that matter:
- **Measured normal behaviour.** In a 20-minute normal run, landed-to-queryable was p50 7.5 s, p95 13.8 s, max 20.7 s, and 0 files over 30 s (latency_report.md). The healthy gap to the bar is about 10–20 s.
- **The commonest failure stops the alerter too.** If the job dies, an alert inside the job dies with it.
- **A quiet feed is not stale.** If the storefront stops sending files there is nothing to be fresh about; a "stale" alert would send the on-call person to the wrong place.
- **No spamming.** "An alert that fires every minute of a flash sale is as useless as none."
- **The channel.** The lab offers a local mail catcher (Mailpit) as the channel a person would see.

## Decision

A separate process, `jobs/freshness_monitor.py`, runs in its **own container** (started from the same image with `docker compose run --no-deps`). It keeps working if the job, or the whole Spark container, dies.

**Every 15 s** it computes:

> **freshness = max( age of the oldest file in `landing/` that is not yet in `file_ingest_log`, the worst landed→committed time of files committed since the last check )**

| Setting | Value | Why |
|---|---|---|
| Threshold | **30 s** | It's Nana's bar, and it sits above the measured normal p95 (13.8 s) and max (20.7 s). |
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
  - **Demonstrated:** see *What this survives*.
- **What this costs:**
  - **One more small container to keep running.** If the monitor itself dies, nothing alerts. Mitigation: `status.sh` lists it, and the runbook start sequence includes it.
  - **The folder listing grows with unprocessed files only,** because processed files are archived out of `landing/`.
- **What it costs the client if I am wrong:**
  - If 2 × 15 s hysteresis is too slow for a promotion, Nana hears about staleness about 1 minute after it starts rather than 30 s.
  - If the threshold were set below normal peaks, people would learn to ignore the emails. The measured normal max (20.7 s) leaves 9 s of headroom; the flash-sale run is in latency_report.md.
- **What would make me revisit this:**
  - Flash-sale p95 approaching 30 s, at which point the threshold would fire on healthy behaviour.
  - A real paging channel replacing Mailpit.
  - A monitor-of-the-monitor requirement.

## What this survives

| Scenario | Expected behaviour | Evidence |
|---|---|---|
| 20-minute normal run | 0 breaches, 0 emails | monitor log during `latency_normal20`, 2026-12-17 11:43–12:01 UTC |
| Job stopped while files keep landing | FIRING after about 45–60 s, RESOLVED after restart + catch-up | demonstration in `docs/evidence/freshness_demo/` |
| Feed stops (no files) | no FIRING; one FEED QUIET after 10 min | demonstration in `docs/evidence/freshness_demo/` |
| Database down | FIRING with "database unreachable" in the detail | not demonstrated (by design) |
