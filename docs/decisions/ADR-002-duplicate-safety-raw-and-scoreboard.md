# ADR-002: Make raw events duplicate-safe with a global primary key, and the scoreboard duplicate-safe by recomputing it from raw events

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Maame Afua Ayisi, pipeline engineer

## Context

Double-counting scares Nana more than slowness, and she wants a plain yes or no for **raw events** and for **scoreboard counts** separately. The feed duplicates in four ways (data_findings F-01):
1. exact copies in a file
2. re-sent old ids on new payloads
3. whole files replayed under new names
4. late re-sends, which can arrive at any point in history.

Spark adds a fifth: its file sink path is at-least-once. After a crash it re-runs the last uncommitted micro-batch, so the same rows reach `foreachBatch` twice.

Spark's own defences don't cover these:
- The file source remembers file *names*, and a replay uses new names.
- `dropDuplicatesWithinWatermark` forgets ids after the watermark, and a replayed afternoon arrives hours later.
- A streaming aggregation counts every row it sees.

## Decision

1. **Raw events:** `event_id` is the primary key. Every insert is `ON CONFLICT (event_id) DO NOTHING`, so dedup covers **all history**. Within a batch, the earliest copy by (landed time, file, line) wins.
2. **Scoreboard:** it is **not incremented**. For every (category, 1-minute window) a batch inserted into, the row is **recomputed from `raw_events`** and upserted. The scoreboard is therefore a pure function of the deduplicated raw table.
3. **Batch replays:** a `batch_ledger (query_name, batch_id)` row is written in the same transaction. A re-run of a committed batch is skipped; a re-run of an uncommitted batch runs in full.
4. **Quarantine:** keyed on (file, line), `ON CONFLICT DO NOTHING`.

All four happen in **one** PostgreSQL transaction per micro-batch (ADR-001).

**Nana's answer:**
- **Raw events: yes, safe.** An event's id can be stored once, ever, so a re-upload, a re-sent row or a restarted job can't add it twice.
- **Scoreboard: yes, safe.** The scoreboard is re-counted from the de-duplicated events, never added to, so it can't count anything the raw events don't hold once.

## Alternatives considered

### Alternative A: Spark-side dedup with `withWatermark` + `dropDuplicatesWithinWatermark`

- **How it would work:** Spark keeps the ids it has seen for the watermark period (for example 1 h) and drops repeats before writing.
- **Why it is attractive:** Duplicates never reach the database. It's idiomatic Structured Streaming.
- **Why rejected:**
  - It forgets ids after the watermark, so last month's afternoon re-upload (hours later) would pass straight through. To cover 30 h of lateness plus replays, state would hold every id for days: unbounded growth, and lost on any checkpoint change (Drill 2).
  - The PK already does the job globally, and is still needed for Spark's own batch re-runs.
  - As a cheap *first pass* it would save a few hundred conflicting rows per replay. At this volume that isn't worth the extra state.

### Alternative B: Increment the scoreboard from the rows actually inserted (`RETURNING`)

- **How it would work:** `INSERT … RETURNING category, window`, then `UPDATE scoreboard SET purchases = purchases + n`.
- **Why it is attractive:** It's cheaper than a recount, and it's also exactly-once here, because the ledger stops a batch from running twice and `RETURNING` only reports genuinely new rows.
- **Why rejected:**
  - It's only correct if *every* write path increments perfectly forever. Any manual fix, partial repair or bug leaves a permanent drift that nothing corrects.
  - A recount converges by construction. The reconciler's `--repair` and the Drill 2 backfill use the very same SQL, and a late event automatically fixes its old window.
  - The recount costs one indexed range scan per touched window. That's measured inside the 1–1.5 s batch time at today's volume and in the load test (ADR-004).

### Alternative C: Spark streaming aggregation for the scoreboard (`groupBy(window, category)`, update mode)

- **How it would work:** Spark keeps running counts in its state store and emits changed windows each trigger.
- **Why it is attractive:** Windowing is built in, and it's what the drill premise assumes.
- **Why rejected:**
  - It counts rows *before* the database's global dedup, so replays and re-sends inflate it, unless it reads from a deduplicated stream that Spark can't provide across all history.
  - Its state is bound to the checkpoint, so changing the window size or the grouping (Drill 2) strands it.
  - Late events beyond the watermark are dropped for good.

### Alternative D: Dedup on file name or file content hash

- **How it would work:** Skip files already seen by name, or by hash.
- **Why it is attractive:** Cheap, and it catches whole-file replays.
- **Why rejected:** Names change on replay, and a hash misses re-sent ids inside new files (101 rows in the normal run). Duplicates are a row-level problem.

## Consequences

- **What this buys:**
  - **Exactly-once in effect** for both raw events and the scoreboard, even though Spark's `foreachBatch` delivery is at-least-once. The idempotent writes (PK, ledger, recompute) make the second delivery a no-op.
  - **The scoreboard can be rebuilt from raw events at any moment.** That is the whole Drill 2 strategy.
  - **Proved, not claimed:** the reconciler (`jobs/checks/reconcile.py`) recounts everything from the files on disk.
    - After 70 live files plus a 30-file replay (2,406 rows): 5,524 events, 0 inserted by the replay, **13/13 checks PASS**.
    - A deliberate sabotage (5 events deleted, one window inflated by 3) produced **6 FAILs** (7/13 pass). `--repair` restored both: **13/13 PASS** after repair.
    - Repair puts a deleted row back under the batch that originally wrote it, so the job's ledger agrees again. A row the job never wrote (its file was read half-written) is marked as a repair row, so the ledger check still exposes it. Every repair stays recorded in `repair_log`, and each reconcile prints "repairs on record".
    - Run of 2026-12-19, [evidence](../../evidence/replay_sabotage_20261219T150053Z/NOTE.md). An earlier run on 2026-12-18 ended at 12/13 because repair then marked every restored row as a repair row; that run led to this change ([note](../../evidence/replay_sabotage_20261218T160251Z/NOTE.md)).
- **What this costs:**
  - **The PK index on `event_id` grows forever** (one entry per event, about 1.5 M a year at 4,000 orders a day, which is small for PostgreSQL).
  - **Every batch pays a recount of its touched windows.**
  - **The scoreboard is only as current as the last committed batch.**
- **What it costs the client if I am wrong:**
  - If two genuinely different events ever shared an `event_id`, the second would be silently dropped. The simulator does this across separate runs of the same cohort (F-14), which is why every test run starts clean.
  - In production the id is the storefront's unique key. If that assumption failed, counts would be *low*, never double.
- **What would make me revisit this:**
  - Evidence that production `event_id`s are not unique.
  - A scoreboard large enough that per-batch recounts no longer fit the latency budget. At that point, Alternative B with the ledger is the fallback.

## What this survives

| Scenario | Raw events | Scoreboard | Evidence |
|---|---|---|---|
| Exact copy in the same file | dropped by `DISTINCT ON` + PK | recount sees one row | reconcile PASS, normal run |
| Re-sent old id on a new payload | dropped by PK (first arrival wins) | recount | reconcile PASS |
| Whole afternoon re-uploaded under new names | 0 rows inserted | no window touched | replay test, 2026-12-17 11:37 UTC: batches 35–37 inserted 0 |
| Spark re-runs a batch after a crash | ledger skip, or full run if never committed | same | Drill 1 rehearsals (postmortem.md) |
| Late event from yesterday | inserted once | its old window recomputed | reconcile window-by-window PASS |
| Manual damage to the scoreboard | n/a | `reconcile.py --repair` rebuilds | sabotage test |
| Change of scoreboard definition (Drill 2) | untouched | new table backfilled from raw | runbook Drill 2 |
| **Tripling, with a flash sale on top** (64.9 events/s) | **yes**: the key is per event, so volume doesn't change the rule | **yes**: more windows recomputed per batch, same result | measured: every load-test step up to 1,000 events/s reconciled 13/13 ([loadtest_results.md](../loadtest_results.md)) |
| **A swap to a queue** | **yes**: a queue redelivers messages after a restart, which is the same as a re-sent file; the event-id key absorbs it, and a replay onto the topic is the same as today's re-upload | **yes**: still recounted from stored events | **reasoned, not built** (queue stretch not done); `reconcile.py` would need to read the topic instead of the files to prove it |
