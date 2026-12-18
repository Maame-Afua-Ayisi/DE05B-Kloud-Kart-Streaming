# ADR-004: Spark is not justified at Kloud Kart's volume; run the plain Python ingester and keep Spark as the measured fallback

- **Status:** Accepted, pending Nana's sign-off (it changes what she is paying to run)
- **Date:** 2026-12-18
- **Decision owner:** Pipeline engineer (author of this repo)

## Context

Nana asked, fairly, whether Kloud Kart has "big data". A developer proposed polling the folder every minute. The brief asks for a verdict that follows from measurements, gives the simpler design a fair hearing, and names the volume at which the answer flips.

**Volume** (from [volume_translation.txt](../../evidence/volume_translation.txt)):

| Situation | Events/s |
|---|---|
| Today, averaged over 24 h | 1.66 |
| Today, during a flash sale | 21.6 |
| Tripled within a year, during a flash sale (**design peak**) | **64.9** |

**Freshness bar:** 30 s from a file landing to its rows being queryable.

**Hardware:** one laptop-class machine, with the processing container pinned to 2 CPUs and 4 GB ([machine.md](../machine.md)). There is no cloud budget.

**Measurements:** [loadtest_results.md](../loadtest_results.md) has all of them. Both designs share one parsing module and one transactional writer, so they give the same duplicate guarantees and produce identical tables. The only difference is how files are found and read.

| Design | Holds 30 s up to | Breaks by | Memory | CPU at today's rate |
|---|---|---|---|---|
| Spark Structured Streaming, shared folder (default) | 250 events/s | 350 events/s | ~1.5 GB | ~1 CPU busy |
| Spark, Docker volume | 500 events/s | 1,000 events/s | ~1.2–1.5 GB | ~1 CPU busy |
| **Plain Python ingester, 5 s poll** | **1,000 events/s** | 2,000 events/s | 20–130 MB | ~0% |
| Plain Python ingester, 60 s poll | – | fails at 25 events/s | – | – |

**Latency at the design peak's order of magnitude** (100 events/s, steady state):

| Design | Median | p95 |
|---|---|---|
| Spark | 6.7 s | 9.1 s |
| Plain Python ingester | 4.0 s | 6.3 s |

Every step of every design reconciled exactly against the feed.

## Decision

**I recommend running the plain Python ingester (5-second poll) as the production pipeline.** It meets the 30-second bar with about 15× headroom over the tripled flash-sale peak, and it uses a tiny share of the machine.

The Spark job stays in the repo, tested and able to take over on the same tables. **I am not recommending Spark at this volume.**

## Alternatives considered

### Alternative A: Spark Structured Streaming (what was built first)

- **How it would work:** `jobs/ingest/spark_ingester.py`. The file source tracks which files are done in a checkpoint; `foreachBatch` writes through the shared writer.
- **Why it is attractive:**
  - The checkpoint is a well-understood way to track progress.
  - The same code can scale out to a cluster, and could read from a message queue later.
  - It has passed both drill rehearsals.
- **Why rejected (for now):**
  - It is **slower at every rate measured**.
  - It holds about 1.5 GB of memory and keeps about one CPU busy, even at 25 events/s.
  - Its first minute after a restart breaches the target under load: 53–185 files over 30 s at 350–500 events/s.
  - It adds a second progress record (the checkpoint) that has to be kept in step with the database during a code change (Drill 2).
  - Its scale-out advantage needs more machines, which Nana's budget rules out.

### Alternative B: poll the folder once a minute (the developer's proposal)

- **How it would work:** the same plain ingester, with `--poll 60`.
- **Why it is attractive:** the least activity of any design.
- **Why rejected:** it **fails the freshness bar at today's volume**. Measured p95 was 59.6 s, with 32 of 57 files over 30 s, because a file can sit unseen for up to a minute. The idea of a plain poller is right; the interval is wrong.

### Alternative C: a message queue instead of the folder

- **How it would work:** the generator's `--sink kafka` option. Not built; the stretch goal is still open.
- **Why it is attractive:** no folder listing at all, and a natural fit with Spark.
- **Why rejected:**
  - The brief says the folder feed is not being replaced.
  - It adds a broker to run and watch.
  - The measured bottlenecks (folder listing on Windows, then the database at very high rates) do not need it at this volume.

## Consequences

- **What this buys:**
  - Lower latency: p95 about 6 s instead of about 9 s at normal rates.
  - About 15× headroom over the design peak, against about 4× for Spark on the same setup.
  - About 50× less memory.
  - No warm-up breach after a restart.
  - Only one progress record: the database's own file log.
  - A component an on-call teammate can read in one sitting (112 lines).
- **What this costs:**
  - A second ingestion program to maintain alongside the Spark job, kept as the fallback.
  - Drill 1 was rehearsed on both engines, Drill 2 only on Spark. The plain ingester was killed twice while its database write was running (2026-12-18, 08:12:36 and 08:14:10 UTC). Each time the batch rolled back, its 11 files were re-read once after the restart, and reconcile passed 13/13 ([drill1_simple_20261218T081227Z](../../evidence/drill1_simple_20261218T081227Z/), [drill1_simple_20261218T081402Z](../../evidence/drill1_simple_20261218T081402Z/)).
  - For the plain ingester a scoreboard change is simpler than Drill 2: there is no checkpoint to retire. You stop it, add and backfill the new table, and start it with the new `--scoreboards` list. This has not been rehearsed.
  - Some runbook sections (checkpoints, Drill 2's checkpoint handling) are Spark-specific and would need a plain-ingester version.
- **What it costs the client if I am wrong:**
  - If the plain ingester has a bug in tracking which files are done, files could be skipped or re-read. A re-read is harmless (the event-ID key turns it into a no-op). A skip would show up as a reconciliation failure and a freshness alert within about a minute.
  - Switching back to Spark is one command, on the same tables.
- **What would make me revisit this:**
  - **Sustained volume above about 1,000 events/s.** That's about 15× the tripled flash peak and 600× today's average, where the plain ingester broke on this machine.
  - Moving the feed to a message queue.
  - Needing joins or windows that require state held across batches. Today the scoreboard is recomputed from stored events, so no state is needed.
  - Getting more than one machine, which is where Spark's parallelism starts to pay. On 2 CPUs it never overtook the plain design at any rate tested.

## What this survives

- **The volume tripling:** the design peak is 64.9 events/s against a measured 1,000.
- **A flash sale on top of that:** included in the 64.9.
- **A backlog after an outage:** the plain ingester drained a 120-file backlog in 11 s at 1,000 events/s.
- **The re-upload of an afternoon's files:** handled by the same event-ID key as Spark; see ADR-002.
- **Moving landing to a Docker volume:** that only helps both designs. The listing measurement shows the plain directory scan getting 30× faster.
- **A full day of files, not just a 3-minute step: yes, since archiving was added (2026-12-18).** Before, the plain ingester left every file in `landing/` and re-listed the whole folder every 5 s; at 17.8 s per listing of 20,000 files (shared folder), it would have slowed past 30 s within roughly half a day (an extrapolation, not measured). It now moves each committed file to `landing/_archive/`, so a listing only ever sees files not yet loaded. Re-tested: 1,000 events/s p95 9.7 s (12.3 s before), reconcile 13/13; 10-minute run with a mid-write kill, 13/13 ([loadtest_results.md](../loadtest_results.md)).
- **A swap to a queue: Spark would need less change than the plain ingester. Reasoned, not built.** Spark reads a topic by changing its source and keeps its position in its checkpoint; the plain ingester would need a consumer written for it and would track position itself (the queue's consumer group). Neither is needed at today's volume (see Alternative C), so this doesn't change the verdict; it is the main thing Spark would buy later.
- **It does not survive sustained volumes above about 1,000 events/s on this machine.** There the shared database writer becomes the limit for *both* designs (database CPU peaked at 273%). The next step would be smaller batches and a cheaper scoreboard refresh, not Spark.
