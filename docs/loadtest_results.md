# Load test report: throughput and freshness, Spark vs a plain Python ingester

## Target

- **Freshness:** every file's rows queryable within **30 s** of the file landing, at a rate the generator actually achieves.
- **Volume to cover:** Kloud Kart's real volume, from [evidence/volume_translation.txt](../evidence/volume_translation.txt):

| Situation | Events/s |
|---|---|
| Today, averaged over 24 h (4,000 orders/day) | 1.66 |
| Today, during a flash sale (2-hour window) | 21.6 |
| Tripled (growth in a year), averaged | 4.99 |
| **Tripled, during a flash sale (the design peak)** | **64.9** |
| What the shipped feed simulator delivers at default settings | 26.3 |

- **Questions this report answers:**
  1. Where does each design break?
  2. How much headroom is there over 64.9 events/s?
  3. Is Spark needed at all? The verdict is in [ADR-004](decisions/ADR-004-is-spark-justified-at-this-volume.md).

## Method

**Hardware.** Intel i7-1165G7 laptop (4 cores / 8 threads, 31.8 GB) running Windows 11 and Docker Desktop on WSL2. Full details in [machine.md](machine.md).
- **Processing container:** pinned to **2 CPUs and 4 GB**. Spark runs `local[2]` with a 2 GB driver.
- **Database:** PostgreSQL in its own container, no CPU pin.
- **Other load:** the Module 5A containers were running and idle during every run.
- **Freshness monitor:** stopped during the load test (from 14:41 UTC on 2026-12-17) so that the resets between steps would not set it off.

**Engines compared.** Both use the same parsing rules (`jobs/core/parsing.py`) and the same transactional writer (`jobs/core/batch_writer.py`), so they give the same duplicate guarantees and identical tables.

| Engine | What it is | Settings |
|---|---|---|
| **Spark** | `jobs/ingest/spark_ingester.py`, Structured Streaming file source | 5 s trigger, `maxFilesPerTrigger=1000`, processed files archived |
| **Simple** | `jobs/ingest/python_ingester.py`: one Python process lists the folder, reads new files and calls the same writer | 5 s poll (also 60 s, the developer's proposal), 1 s settle, up to 1,000 files per poll |

**Storage compared:**
- **bind:** `landing/` is a Windows folder shared into the container. This is the default setup.
- **volume:** `landing/` is the Docker volume `spark_landing`, the option the compose file suggests when shared folders are slow. The generator then runs in its own container from the same image, with its own CPU allowance.

**One step:**
1. Clean database, landing folder and checkpoint, because the simulator re-uses event IDs between runs (F-14).
2. Start the engine.
3. Run `event_generator.py --cohort cohort_1 --rate R` for 3 minutes.
4. Wait up to 300 s for every landed file to be committed.
5. Reconcile against the feed (`reconcile.py`).
6. Export per-file latency and sample `docker stats` every 5 s.

**What is timed:** for each file, *landed → committed*: the file's modification time when the engine reads it, to the commit of the database transaction that made its rows queryable. Both values are stored per file in `file_ingest_log`.

**Two figures are reported:**
- **All files:** includes the first minute after a cold start.
- **Steady state:** only files that landed 60 s or more after the first file, so engine warm-up is left out.

The step "breaks" when steady-state p95 exceeds 30 s, when the generator achieves less than 80% of the asked rate, or when the backlog has not drained within 300 s.

**Runs:** one run per step, warm machine, cold engine. When the sweep stopped at a break, I added in-between rates.

**Reproduce:**
```
ENGINE=spark  STEP_MIN=3 MAXF=1000 DRAIN_MAX=300 bash scripts/load_test.sh 25 50 100 250 350 500
ENGINE=spark  FS=volume STEP_MIN=3 MAXF=1000 DRAIN_MAX=300 bash scripts/load_test.sh 25 250 350 500 1000
ENGINE=simple STEP_MIN=3 MAXF=1000 DRAIN_MAX=300 bash scripts/load_test.sh 25 50 100 250 350 500 1000 2000
ENGINE=simple POLL=60 STEP_MIN=3 DRAIN_MAX=300 bash scripts/load_test.sh 25
```
Raw rows are in `evidence/loadtest_<engine>[_volume].csv`, with per-step folders holding `file_latency.csv`, `stats.csv`, `reconcile.txt`, `generator.log` and the engine log.

**When:**
- Spark (bind and volume) and simple up to 1,000 events/s: 2026-12-17, 15:04–16:38 UTC.
- Simple at 2,000 and the 60 s poll: 2026-12-18, 07:41–08:06 UTC.

## Results

The generator achieved the asked rate at every step except the last simple step (1,881 of 2,000). **Every step reconciled 13/13:** nothing lost, nothing counted twice, every scoreboard window exact, including the steps that missed the freshness target.

### Spark, landing on the shared Windows folder (default setup)

| Asked events/s | Files | Median (steady) | p95 (steady) | Worst (steady) | p95 / worst (all files) | Files over 30 s | Target met? |
|---|---|---|---|---|---|---|---|
| 25 | 57 | 6.1 s | 8.6 s | 10.1 s | 17.9 / 23.7 s | 0 | **Yes** |
| 50 | 114 | 6.4 s | 8.7 s | 9.6 s | 21.6 / 27.2 s | 0 | **Yes** |
| 100 | 231 | 6.7 s | 9.1 s | 10.5 s | 21.3 / 29.1 s | 0 | **Yes** |
| 250 | 563 | 14.5 s | 20.6 s | 23.9 s | 25.1 / 33.8 s | 13 (start-up only) | **Yes once warm** |
| 350 | 795 | 24.5 s | 36.7 s | 40.6 s | 36.2 / 40.6 s | 190 | **No** |
| 500 | 1,126 | 56.1 s | 77.3 s | 82.3 s | 75.8 / 82.3 s | 1,067 | **No** |

### Spark, landing on a Docker volume

| Asked events/s | Files | Median (steady) | p95 (steady) | Worst (steady) | p95 / worst (all files) | Files over 30 s | Target met? |
|---|---|---|---|---|---|---|---|
| 25 | 57 | 6.7 s | 8.6 s | 9.2 s | 20.9 / 25.0 s | 0 | **Yes** |
| 250 | 563 | 6.9 s | 11.1 s | 13.6 s | 19.8 / 29.1 s | 0 | **Yes** |
| 350 | 795 | 7.9 s | 17.5 s | 23.7 s | 46.2 / 53.9 s | 185 (start-up only) | **Yes once warm** |
| 500 | 1,126 | 11.1 s | 15.2 s | 18.9 s | 29.4 / 38.2 s | 53 (start-up only) | **Yes once warm** |
| 1,000 | 2,233 | 38.0 s | 61.2 s | 67.3 s | 71.0 / 79.9 s | 1,897 | **No** |

### Simple Python ingester, shared Windows folder, 5 s poll

Up to 1,000 events/s there is no warm-up to leave out: the steady-state and all-files figures differ by less than 1 s. At 2,000 events/s, past the breaking point, they do not (median 476.7 s all files, 544.7 s steady state; `evidence/loadtest_simple.csv`).

| Asked events/s | Files | Median | p95 | Worst | Files over 30 s | Target met? |
|---|---|---|---|---|---|---|
| 25 | 57 | 3.6 s | 5.8 s | 6.2 s | 0 | **Yes** |
| 50 | 114 | 3.8 s | 6.0 s | 6.1 s | 0 | **Yes** |
| 100 | 231 | 4.0 s | 6.3 s | 6.7 s | 0 | **Yes** |
| 250 | 563 | 4.2 s | 6.4 s | 7.5 s | 0 | **Yes** |
| 350 | 795 | 4.7 s | 7.0 s | 7.9 s | 0 | **Yes** |
| 500 | 1,126 | 5.2 s | 7.5 s | 8.4 s | 0 | **Yes** |
| 1,000 | 2,232 | 7.4 s | 12.3 s | 15.8 s | 0 | **Yes** |
| 2,000 (achieved 1,881) | 4,195 | 477 s | 590 s | 599 s | 4,053 | **No**: backlog of 3,618 files, not drained in 300 s |

**Re-test after adding archiving (2026-12-18).** The table above ran with processed files left in `landing/`, so every 5-second poll re-listed a folder that grows all day. A 20,000-file folder takes 17.8 s to list on the shared folder (listing cost, below): at one file every 3 s that is under a day of files, a slowdown the 3-minute steps could not show. The ingester now moves each file to `landing/_archive/` once its batch has committed. A first version moved files to `checkpoints/` instead, a different mount, so each move was a copy and failed freshness at 1,000 events/s; the fixed version renames within the same mount.

| 1,000 events/s, shared folder, 5 s poll | p95 (all files) | Worst | Files over 30 s | Reconcile |
|---|---|---|---|---|
| Before archiving (row above) | 12.3 s | 15.8 s | 0 | 13/13 |
| Archiving to another mount (copy + delete), superseded | 220.4 s | 231.0 s | 1,702 of 2,231 | 13/13 |
| **Archiving to `landing/_archive` (rename), current** | **9.7 s** | **12.3 s** | **0 of 2,232** | **13/13** |

A 10-minute normal run of the current version: p95 6.0 s, at most 4 files in `landing/` at any time, a kill -9 mid-write recovered with reconcile 13/13, and a committed file put back in `landing/` was archived at restart without being counted again. Evidence: [loadtest_simple_archive/NOTE.md](../evidence/loadtest_simple_archive/NOTE.md), [python_archiving_20261218T140502Z/](../evidence/python_archiving_20261218T140502Z/).

### Simple Python ingester, 60 s poll (the developer's proposal)

| Asked events/s | Files | Median | p95 | Worst | Files over 30 s | Target met? |
|---|---|---|---|---|---|---|
| 25 | 57 | 36.0 s | 59.6 s | 62.7 s | 32 of 57 | **No.** By design: a file can wait up to 60 s before it is even seen. No higher rate was run. |

### Breaking points and headroom over the design peak (64.9 events/s)

| Design | Holds 30 s up to | Breaks by | Headroom over 64.9 events/s |
|---|---|---|---|
| Spark, shared folder | 250 events/s | 350 events/s | about 4× |
| Spark, Docker volume | 500 events/s | 1,000 events/s | about 8× |
| Simple, 5 s poll, shared folder | 1,000 events/s | 2,000 events/s | about 15× |
| Simple, 60 s poll | none (fails at 25) | – | – |

### Resources (`docker stats` every 5 s, processing container; 200% = both CPUs)

| Design and rate | CPU average | CPU peak | Memory peak | Database CPU peak |
|---|---|---|---|---|
| Spark, 25 events/s, shared folder | 96% | 218% | 1,564 MiB | 33% |
| Spark, 250 events/s, shared folder | 115% | 204% | 1,467 MiB | 40% |
| Spark, 500 events/s, volume | 129% | 221% | 1,181 MiB | 57% |
| Simple, 25 events/s | 0% | 3% | 22 MiB | 16% |
| Simple, 250 events/s | 5% | 59% | 75 MiB | 112% |
| Simple, 1,000 events/s | 10% | 35% | 33 MiB | 121% |
| Simple, 2,000 events/s (broken) | 11% | 112% | 129 MiB | 273% |

At today's feed rate Spark keeps about one CPU busy and holds about 1.5 GB. The simple ingester uses almost nothing.

## Before / after

**Listing cost**, measured with `jobs/measure/folder_listing_cost.py` (one listing of a folder holding N files). Spark's file source makes this kind of listing on every trigger.

| Stage | Before (shared Windows folder) | After (Docker volume) | Change |
|---|---|---|---|
| Spark listing, 100 files | 0.80 s | 0.28 s | 2.9× faster |
| Spark listing, 1,000 files | 6.96 s | 1.68 s | 4.2× faster |
| Spark listing, 5,000 files | 35.0 s | 6.3 s | 5.6× faster |
| Spark listing, 20,000 files | 152.7 s | 15.4 s | 9.9× faster |
| Plain directory scan, 1,000 files | 0.76 s | 0.025 s | 30× faster |

Evidence: [listing_cost.txt](../evidence/listing_cost.txt), [listing_cost_volume.txt](../evidence/listing_cost_volume.txt).

**Spark at 500 events/s, where a cycle's time goes** (batch 4, shared folder, from the job's progress log):

| Part of the cycle | Time |
|---|---|
| Finding new files (`latestOffset`) | 10.3 s |
| Opening and planning them (`getBatch`) | 8.0 s |
| Parsing and writing to PostgreSQL (`addBatch`) | 17.5 s |
| **Whole cycle** | **37.9 s** for 189 files |

Moving landing to a volume raised Spark's breaking point from 250–350 to 500–1,000 events/s.

**Effect on the 30-second target:**

| Scenario | Before | After |
|---|---|---|
| Spark steady p95 at 250 events/s | 20.6 s | 11.1 s |
| Spark at 500 events/s | fails, 77.3 s | holds, 15.2 s |

## Caveats

- **One run per step.** The tables show where each design breaks, not exact figures. The breaking points have one in-between rate each (350 for Spark on the shared folder); the true limits lie somewhere inside the ranges given.
- **Spark's first minute after a start is slow.** The first files waited 18–31 s at every rate, and at 350–500 events/s on the volume, 53–185 files went over 30 s before it warmed up. A restart during a busy flash sale would breach the target for about a minute. The simple ingester has no such start-up cost.
- **These are 3-minute steps.** The 20-minute runs in [latency_report.md](latency_report.md) showed a slowdown in the second half that the short steps cannot show. Long-run behaviour above 25 events/s was not tested.
- **Why the simple ingester broke at 2,000 events/s:** once it fell behind, each poll picked up 1,000 files (about 81,000 rows) and a batch that size took 120–200 s. The ingester's own CPU stayed low (11% average) while the database peaked at 273%. Recomputing the scoreboard for the touched windows is the likely cost, but it was not profiled. Spark uses the same writer, so this probably also limits Spark at high rates.
- **What the volume costs.** The landing folder is no longer a plain Windows folder: it is visible only through Docker. The generator has to write into the volume, which is how production's upload process would have to be set up too. Nothing else in the pipeline changed.
- **Where the generator ran.** On the shared folder it ran on the Windows host. On the volume it ran in a separate container. In both cases it achieved the asked rate up to 1,000 events/s.
- **`maxFilesPerTrigger`.** The load test used 1,000 so Spark could catch up from a backlog. The job's normal default stays at 50: at normal rates a batch holds 1–3 files, and the failure seen at high rates came from oversized batches. The two settings were not compared head to head.
- **Bugs this load test found and fixed:**
  - The test's own "has the backlog drained?" check counted a file twice while Spark was archiving it.
  - The reconciler ordered files by modification time, which archiving resets; it now uses the file's sequence number.

  In both cases the data in the database was correct. Fixes: commit after `f12a5ee`.
