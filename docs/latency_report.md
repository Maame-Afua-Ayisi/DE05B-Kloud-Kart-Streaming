# Landed-to-queryable latency report

## Target

A file's rows must be queryable in PostgreSQL **within 30 seconds of the file landing** in the folder, shown on a real run.

## Method

- **Hardware / container spec** (full detail in [machine.md](machine.md)):

  | Item | Value |
  |---|---|
  | Host CPU | Intel Core i7-1165G7 (4 cores / 8 threads) |
  | Host RAM | 31.8 GB |
  | OS | Windows 11 Business 10.0.26300 |
  | Docker Desktop | 29.9.2, WSL2 backend, 8 CPUs / 15.5 GiB visible |
  | Spark container | `SPARK_CPUS=2` (CFS quota 200000/100000), `SPARK_MEM_LIMIT=4g`, `SPARK_DRIVER_MEMORY=2g`, Spark run as `local[2]` |
  | Storage | landing and checkpoints are bind mounts from the Windows filesystem |
  | Other load | the Module 5A containers were running but idle. The freshness monitor container (one listing + 2 queries every 15 s) was running during all three runs |

- **What was timed:** from the file's **modification time** (`_metadata.file_modification_time`, the moment the file appeared complete under its final name) to **`committed_at`** (`clock_timestamp()` stamped inside the batch's PostgreSQL transaction, immediately before `COMMIT`). Per file, from `file_ingest_log.latency_s`.
  - The rows become visible at `COMMIT`, a few milliseconds after `committed_at`. That is too small to change any figure here.
  - The figure includes everything: the wait for the next 5 s trigger, Spark's folder listing and checkpoint writes, parsing, and the whole database transaction (insert, quarantine, scoreboard recompute, ledger).
- **Clocks:** the file mtime as seen inside the container was within **2 ms** of the host's write time. The database clock agreed with the host to within the 0.1–0.2 s overhead of `docker exec` ([evidence/clock_alignment.txt](../evidence/clock_alignment.txt)). All three share the WSL2 VM's clock, so the bind mount introduces no skew.
- **Runs:**
  - Each run started from a clean database, landing folder and checkpoint (`scripts/reset_test_env.sh`), because same-cohort generator runs re-use event ids (data_findings F-14).
  - The job was started fresh (**cold JVM**) and the generator started as soon as the query reported `query_started`, so the cold first batches are **included**.
  - All files are reported; nothing is excluded.
  - **Power:** the Windows power log shows no sleep or standby during any of the three runs. The machine idled into standby at 12:38 and at 11:11, both outside the runs.
- **Job settings:** processing-time trigger **5 s**, `maxFilesPerTrigger` **50**. Processed files are archived (`cleanSource=archive` to `checkpoints/landing_archive`) except in run 1.
- **How to reproduce:**

  ```bash
  bash scripts/measure_latency.sh normal20 --minutes 20
  bash scripts/measure_latency.sh flash10  --minutes 10 --flash-sale
  python tools/latency_stats.py evidence/latency_normal20/file_latency.csv
  ```

  Each run's directory under `evidence/latency_<label>/` holds:
  - `run.txt` (timestamps)
  - `generator.log`
  - `file_latency.csv` (one row per file)
  - `stats.csv` (`docker stats` every 5 s)
  - `job.log` (one JSON line per batch and per trigger)
  - `reconcile.txt`
  - `summary.txt`

## Results

| Scenario | Runs | Files / rows | Median | p95 | Worst | Files > 30 s | Target met? |
|---|---|---|---|---|---|---|---|
| **Normal feed, 20 min** (final config, archive on), 2026-12-17 12:04–12:24 UTC | 1 | 399 / 31,538 | **6.25 s** | **10.94 s** | **23.24 s** | **0** | **Yes** |
| **Flash sale, 10 min** (`--flash-sale`), 12:25–12:35 UTC | 1 | 200 / 35,428 | **4.36 s** | **7.56 s** | **12.39 s** | **0** | **Yes** |
| Normal feed, 20 min (archive off), 11:39–11:59 UTC | 1 | 399 / 31,538 | 7.51 s | 13.80 s | 20.67 s | 0 | Yes |

p99: 15.59 s, 10.59 s and 16.88 s respectively.

Every run ended with the reconciler passing **13/13 checks**: every row accounted for, nothing duplicated, every scoreboard window equal to a recount from the files.

The feed rates delivered, from the generator's own row counts:

| Run | Rows | Seconds | Events/s |
|---|---:|---:|---:|
| Normal | 31,538 | 1,201 | 26.3 |
| Flash sale | 35,428 | 602 | 58.9 |

**What one micro-batch costs** (final config, from Spark's progress events, batches carrying data):

| Stage | Normal 20 min: p50 / p95 / max | Flash 10 min: p50 / p95 / max |
|---|---|---|
| Listing the folder (`latestOffset`) | 3,112 / 4,531 / 9,453 ms (see Caveats) | 192 / 2,685 / 3,633 ms |
| Checkpoint write: planned batch (`walCommit`) | 213 / 403 / 1,096 ms | 162 / 304 / 872 ms |
| Our write: parse + one PostgreSQL transaction (`addBatch`) | 1,097 / 1,833 / 9,803 ms | 1,008 / 1,856 / 9,391 ms |
| Checkpoint write: finished batch (`commitOffsets`) | 207 / 356 / 1,898 ms | 186 / 305 / 956 ms |
| Whole trigger | 4,672 / 6,264 / 11,926 ms | 1,682 / 4,378 / 11,426 ms |

The maxima are the cold first batch, about 9–12 s, while the JVM compiles the query.

**Resources** (`docker stats` every 5 s):

| Run | Spark CPU avg / max | Spark memory avg / max | Database CPU max |
|---|---|---|---|
| Normal, final config | 34% / 198% of 200% | 1,464 / 1,547 MiB of 4 GiB | 65% |
| Flash sale | 35% / 195% | 1,331 / 1,379 MiB | 59% |

The CPU peaks are the cold start.

**30 seconds held**, with the worst single file at 23.2 s and 95% of files under 11 s.

## Before / after

| Query / stage | Before | After | Change |
|---|---|---|---|
| Processed files left in `landing/` → archived out of it (normal 20 min): median latency | 7.51 s | 6.25 s | −1.3 s |
| Same: p95 latency | 13.80 s | 10.94 s | −2.9 s |
| Same: worst file | 20.67 s | 23.24 s | +2.6 s (one file in the second half of the run; see Caveats) |
| Files in the listed folder at end of run | 399 | 1–3 | the listing no longer grows with the day's files |

Archiving matters more over a day than over 20 minutes. A full day at today's simulated rate is about 28,800 files in one folder. The direct listing-cost measurement is in [loadtest_results.md](loadtest_results.md).

## Caveats

- **Second-half slowdown, cause not yet identified.** In **both** 20-minute runs, the median latency per quarter of the run went up about 10 minutes in:

  | Run | Q1 | Q2 | Q3 | Q4 |
  |---|---:|---:|---:|---:|
  | archive off | 5.1 s | 5.5 s | 10.0 s | 10.1 s |
  | archive on | 4.8 s | 4.4 s | 8.5 s | 7.8 s |

  - In the final run it shows as a step in Spark's folder-listing time, from about 0.2 s to 3.1–5 s, between batch 108 (12:13:11) and batch 109 (12:13:19), staying high after that.
  - It is **not** the folder size: with archiving on, landing held 1–3 files at the time.
  - It is **not** standby: there were no power events in that window.
  - The 10-minute flash run never reached it.
  - My working hypothesis is metadata slowdown in the Windows-to-WSL2 bind mount after many file creates and renames in one folder. The compose file warns that these shared folders are slow, and suggests a Docker volume instead.
  - It stayed well inside the bar (p95 10.9 s). The load test's listing measurements test the hypothesis. A production host on a native Linux filesystem wouldn't have this layer.
- **Single runs.** One run per scenario, each fully reported, with no best-of-N selection. The two normal runs agree to within about 1.3 s at the median and 2.9 s at p95.
- **The simulator is not production.** The simulator's normal feed (26 events/s) is **about 16×** Nana's real average (4,000 orders a day ≈ 1.66 events/s, using the feed's 2.78% purchase share) and above her real flash-sale peak (about 21.6 events/s) ([evidence/volume_translation.txt](../evidence/volume_translation.txt)). These runs are therefore harder than today's real traffic.
- **The flash run was faster than the normal run.** A flash sale doesn't change the file interval (still about 3 s), only rows per file, and the 10-minute run ended before the slowdown above appeared.
- **Cold start counts.** The first batch after a (re)start takes 9–12 s. After Drill 1, the first minute after restart includes that cost on top of the backlog. It is measured in the post-mortem.
- **Laptop power.** An idle laptop goes into Modern Standby (observed 12:38–13:26 UTC), and nothing runs during it. Later long runs used `tools/keep_awake.ps1`, a process-scoped "stay awake" request that changes no settings. A production host must not sleep.
