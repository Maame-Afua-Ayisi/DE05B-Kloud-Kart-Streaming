# ADR-001: Write each micro-batch to PostgreSQL in one psycopg transaction: COPY into a temp table, then INSERT … ON CONFLICT

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Maame Afua Ayisi, pipeline engineer

## Context

PostgreSQL is the analytics database and isn't changing. Each micro-batch has to land four things together:
1. the raw events, without duplicates
2. the quarantined lines
3. the scoreboard windows the batch touched
4. a per-file latency and ledger record.

Three requirements drive the choice:
- **Duplicate safety.** The feed re-sends ids and replays whole files (data_findings F-01), so the write must be an *upsert-or-skip* on `event_id`, not a blind append.
- **Atomicity.** If the job dies mid-batch (Drill 1), the database must hold either all of that batch or none of it.
- **Speed.** Landed-to-queryable must stay under 30 s. At today's volume a micro-batch is 1–3 files, 40–360 rows.

Spark's built-in JDBC sink only appends (or overwrites) a whole DataFrame. It can't express `ON CONFLICT`, and it commits per partition, not per batch.

## Decision

The streaming query uses `foreachBatch`. For each micro-batch the driver opens **one** psycopg transaction that:
1. takes an advisory lock and checks the batch ledger
2. `COPY`s the parsed rows into a temp table
3. runs `INSERT … SELECT DISTINCT ON (event_id) … ON CONFLICT (event_id) DO NOTHING RETURNING …`
4. inserts quarantine rows with `ON CONFLICT DO NOTHING`
5. recomputes the touched scoreboard windows
6. writes the file log and the ledger row
7. commits.

Credentials come only from `PG*` environment variables, which psycopg reads itself.

## Alternatives considered

### Alternative A: Spark JDBC writer, append mode

- **How it would work:** `batch_df.write.jdbc(url, "raw_events", mode="append")` inside `foreachBatch`, or the same at the end of a static write.
- **Why it is attractive:** One line of code. It's the textbook pattern, and it writes from the executors in parallel.
- **Why rejected:**
  - With a PK on `event_id`, the first duplicate raises a unique violation and **fails the whole batch**. The query then crashes in a loop on the replayed batch.
  - Without the PK, every duplicate is stored: +51% purchases on a replay (F-01).
  - Writes commit per partition, so a crash leaves a half-written batch.
  - It can't update the scoreboard, the ledger or the latency log in the same transaction.

### Alternative B: JDBC writer into a staging table, then a separate SQL merge

- **How it would work:** Append to `stage_raw` with JDBC, then open a second connection and run `INSERT … SELECT … ON CONFLICT` plus the scoreboard SQL.
- **Why it is attractive:** It keeps the bulk load in Spark and the merge in SQL.
- **Why rejected:**
  - Two separate commits. A crash between them leaves staged rows that the replayed batch appends again, so the staging table needs its own dedup and cleanup.
  - It needs a JDBC URL with credentials passed through Spark options (`--conf` or the URL), the exact path the security rule forbids.
  - psycopg's `COPY` into a session temp table does the same job inside one transaction.

### Alternative C: Row-by-row `INSERT … ON CONFLICT` with `executemany`

- **How it would work:** The same transaction, but one statement per row instead of `COPY`.
- **Why it is attractive:** Simpler code, no temp table.
- **Why rejected:** A round trip per row. It's fine at 100 rows/s but limits throughput well before the load-test targets. `COPY` into a temp table and one set-based `INSERT` gives the same semantics with a single bulk transfer.

### Alternative D: Streaming aggregation in Spark (update mode) with a custom upsert sink for the scoreboard

- **How it would work:** `groupBy(window, category).count()` in Spark, writing changed rows each trigger.
- **Why it is attractive:** Spark computes the scoreboard, and windowing is built in.
- **Why rejected:**
  - Spark's state counts every row it sees, so a replayed file is counted again (its dedup is per batch or per watermark, not global).
  - The state is tied to the checkpoint, so Drill 2-style changes strand it.
  - Late events beyond the watermark are dropped.

  ADR-002 covers the scoreboard choice in full.

## Consequences

- **What this buys:**
  - **Atomicity per micro-batch.** Rollback on any error, ledger skip on a replayed batch.
  - **Global dedup by the database,** not by Spark state.
  - **Scoreboard, quarantine and latency in the same commit as the rows they describe,** so they can never disagree.
  - **No credential ever passes through Spark configuration.**
  - **Measured: about 1–1.5 s per batch at today's volume** (normal-feed run, 2026-12-17; the full numbers are in `latency_report.md`).
- **What this costs:**
  - **The batch is collected to the driver** (`collect()`), so batch size is bounded by driver memory (2 GB) and the write is single-threaded. The load test (ADR-004) measures where that bites.
  - **More code than a one-line JDBC write:** about 80 lines in `write_batch()`.
- **What it costs the client if I am wrong:** If driver-side collection becomes the bottleneck at tripled volume plus a flash sale, freshness slips past 30 s during peaks. It doesn't affect correctness: the alert (ADR-005) fires and the numbers stay exact.
- **What would make me revisit this:**
  - Batches above roughly the size where the driver collect dominates the batch time (see ADR-004).
  - A move to a distributed database sink.
  - A need for sub-second latency.

## What this survives

- **The job killed mid-batch (Drill 1).** The open transaction rolls back. Spark re-runs the batch from its offset log, and the ledger has no row for it, so it runs in full, once.
- **The job killed after COMMIT but before Spark records the batch as done.** Spark re-runs the batch, finds its ledger row, and skips it. *By design; shown in the Drill 1 rehearsals (runbook / postmortem).*
- **A whole-afternoon re-upload.** `ON CONFLICT (event_id) DO NOTHING` inserts zero rows. Measured 2026-12-19: 30 replayed files (2,406 rows), 0 inserted, reconciliation 13/13 PASS ([evidence](../../evidence/replay_sabotage_20261219T150053Z/NOTE.md)).
- **A brief database outage.** Five retries with backoff (2–10 s), then the job stops. The freshness alert fires and the runbook restarts it. No partial batch is possible.
- **Two job instances started by mistake.** The advisory lock serialises their writes, and the ledger makes a batch id already committed a no-op. *By design; not tested.* `scripts/start_spark_ingester.sh` also refuses to start a second copy.
- **Tripling, with a flash sale on top (64.9 events/s): yes, measured.** The same write path held a steady p95 of 9.1 s at 100 events/s and stayed under 30 s up to 250 events/s on the shared folder (500 on a Docker volume); every load-test step reconciled 13/13 ([loadtest_results.md](../loadtest_results.md)). It breaks at 350 events/s on the shared folder, about 5× the design peak.
- **A swap to a queue: yes, with small changes. Reasoned, not built** (the queue stretch was not done). The writer sits inside `foreachBatch` and does not care where a batch came from; the transaction, the `ON CONFLICT` insert, the scoreboard recompute and the ledger keyed on (query, batch id) stay as they are. What changes: Spark's checkpoint would record topic offsets instead of file names, and the per-file columns (`source_file`, `source_line`, `landed_at`, and the `file_ingest_log` table) would have to hold topic, partition, offset and the broker's timestamp instead.
