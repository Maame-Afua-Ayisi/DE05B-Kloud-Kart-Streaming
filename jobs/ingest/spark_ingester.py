#!/usr/bin/env python3
"""
spark_ingester.py - Kloud Kart shopper events: landing folder -> PostgreSQL.

A Spark Structured Streaming query (file source, processing-time trigger,
checkpointed), not a timed loop. Each micro-batch:

  1. Spark lists new events_*.csv files and reads each one whole (so every line
     keeps its line number), with the file's modification time as landed_at.
  2. A short read (file still being written when listed) is re-read from disk.
  3. Lines are split, header lines dropped by content, and parsed by
     parsing.spark_parse(): the Spark mirror of the shared rules.
  4. foreachBatch writes the batch in ONE PostgreSQL transaction:
       ledger check (skip if batch already committed) ->
       COPY valid rows to a temp table -> INSERT .. ON CONFLICT (event_id) DO NOTHING ->
       quarantine rows (ON CONFLICT (file, line) DO NOTHING) ->
       recompute every (category, minute) window touched, from raw_events ->
       per-file ingest/latency log -> ledger row -> COMMIT.

Credentials come only from the environment (PGHOST, PGUSER, PGPASSWORD, ...):
psycopg reads them itself. Nothing here prints or passes a password.

Run (inside the spark container):
    spark-submit /opt/kloudkart/jobs/ingest/spark_ingester.py --version v1
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
import urllib.parse

os.environ["TZ"] = "UTC"
time.tzset()
sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "core")
)  # jobs/core

import psycopg  # noqa: E402  (OperationalError in the retry loop)
from pyspark.sql import SparkSession, functions as F  # noqa: E402

import parsing as P  # noqa: E402
import scoreboard as SB  # noqa: E402

UTC = dt.timezone.utc


from batch_writer import DB, VALID_COLS, _ts, log, write_batch  # noqa: E402


# ------------------------------------------------------------------ the batch
def make_batch_fn(spark, cfg):
    def process(batch_df, batch_id):
        started = dt.datetime.now(UTC)
        conn = DB.get()
        # cheap pre-check: a replayed batch is skipped before any Spark work
        if conn.execute(
            "SELECT 1 FROM batch_ledger WHERE query_name=%s AND batch_id=%s", (cfg.query_name, batch_id)
        ).fetchone():
            conn.commit()
            log("batch_skipped_already_committed", batch_id=batch_id)
            return
        conn.commit()

        batch_df = batch_df.persist()
        meta = batch_df.select("path", "landed_at", F.length("value").alias("nchars")).collect()
        if not meta:
            batch_df.unpersist()
            return

        # short-read self-heal: a file listed while being written (non-atomic
        # copy) is read again from disk once its size is stable
        fixes = []
        for m in meta:
            local = urllib.parse.unquote(urllib.parse.urlparse(m["path"]).path)
            try:
                size = os.path.getsize(local)
            except OSError:
                continue
            if size != m["nchars"]:
                for _ in range(20):
                    time.sleep(0.1)
                    s2 = os.path.getsize(local)
                    if s2 == size:
                        break
                    size = s2
                with open(local, encoding="utf-8", newline="") as fh:
                    fixes.append((m["path"], m["landed_at"], fh.read()))
                log(
                    "short_read_reread",
                    batch_id=batch_id,
                    file=os.path.basename(local),
                    bytes_listed=m["nchars"],
                    bytes_on_disk=size,
                )
        src = batch_df
        if fixes:
            fixed = spark.createDataFrame(fixes, "path string, landed_at timestamp, value string")
            src = batch_df.filter(~F.col("path").isin([f[0] for f in fixes])).unionByName(fixed)

        lines = (
            src.select(
                F.element_at(F.split("path", "/"), -1).alias("source_file"),
                "landed_at",
                F.posexplode(F.split("value", r"\r?\n")).alias("pos", "line"),
            )
            .withColumn("source_line", F.col("pos") + 1)
            .drop("pos")
        )
        rows = (
            P.spark_parse(lines.filter(~F.col("line").startswith("event_id,") & (F.col("line") != "")))
            .select(
                "source_file",
                "source_line",
                "landed_at",
                "line",
                "reason",
                *[c for c in VALID_COLS if c not in ("source_file", "source_line", "landed_at")],
            )
            .collect()
        )
        line_stats = (
            lines.groupBy("source_file")
            .agg(
                F.sum(F.when(F.col("line") != "", 1).otherwise(0)).alias("physical"),
                F.sum(F.when(F.col("line").startswith("event_id,"), 1).otherwise(0)).alias("header"),
            )
            .collect()
        )
        batch_df.unpersist()

        files = {}
        for m in meta:
            name = m["path"].rsplit("/", 1)[-1]
            files[name] = {
                "source_file": name,
                "landed_at": m["landed_at"],
                "physical": 0,
                "header": 0,
                "data": 0,
                "valid": 0,
                "quarantined": 0,
            }
        for s in line_stats:
            files[s["source_file"]].update(physical=s["physical"], header=s["header"])
        valid, quarantined = [], []
        for r in rows:
            d = r.asDict()
            f = files[d["source_file"]]
            f["data"] += 1
            if d["reason"] is None:
                valid.append(d)
                f["valid"] += 1
            else:
                quarantined.append(d)
                f["quarantined"] += 1

        for attempt in range(1, 6):
            try:
                res = write_batch(DB.get(), cfg, batch_id, list(files.values()), valid, quarantined, started)
                break
            except psycopg.OperationalError as e:
                DB.reset()
                log("db_retry", batch_id=batch_id, attempt=attempt, error=type(e).__name__)
                if attempt == 5:
                    raise
                time.sleep(2 * attempt)
        if res is None:
            log("batch_skipped_already_committed", batch_id=batch_id)
            return
        lat = [(dt.datetime.now(UTC) - _ts(f["landed_at"])).total_seconds() for f in files.values()]
        log(
            "batch_committed",
            batch_id=batch_id,
            files=len(files),
            data_rows=len(rows),
            quarantined=len(quarantined),
            **res,
            max_landed_to_commit_s=round(max(lat), 2),
            took_s=round((dt.datetime.now(UTC) - started).total_seconds(), 2),
        )

    return process


# ------------------------------------------------------------------ main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--version", default="v1", help="query version: names the checkpoint and the ledger query"
    )
    ap.add_argument("--landing", default=os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
    ap.add_argument(
        "--checkpoint-root", default=os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints")
    )
    ap.add_argument("--trigger-seconds", type=float, default=5.0)
    ap.add_argument("--max-files-per-trigger", type=int, default=50)
    ap.add_argument(
        "--archive-dir",
        default=os.environ.get("ARCHIVE_DIR", "/opt/kloudkart/checkpoints/landing_archive"),
        help="cleanSource=archive into this folder ('' = keep files in landing). Spark refuses an "
        "archive inside the source folder; checkpoints/ is the only other writable mount.",
    )
    ap.add_argument(
        "--scoreboards",
        default="v1",
        help="comma list of scoreboard specs this job maintains (e.g. v1,v2 during a Drill 2 parallel run)",
    )
    ap.add_argument("--shuffle-partitions", type=int, default=2)
    cfg = ap.parse_args()
    cfg.query_name = f"stream_{cfg.version}"
    cfg.scoreboard_specs = [SB.get(n) for n in cfg.scoreboards.split(",")]
    checkpoint = os.path.join(cfg.checkpoint_root, f"stream_{cfg.version}")

    spark = (
        SparkSession.builder.appName(f"kloudkart-{cfg.query_name}")
        .master("local[2]")  # the container's 2-CPU quota
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # schema SQL is applied by scripts/apply_sql.sh; refuse to start without it
    conn = DB.get()
    missing = [
        t
        for t in ["raw_events", "quarantine", "batch_ledger", "file_ingest_log"]
        + [sp["table"] for sp in cfg.scoreboard_specs]
        if conn.execute("SELECT to_regclass(%s)", (t,)).fetchone()[0] is None
    ]
    conn.commit()
    if missing:
        sys.exit(f"missing tables {missing}: apply sql/ first (scripts/apply_sql.sh)")

    reader = (
        spark.readStream.format("text")
        .option("wholetext", "true")
        .option("pathGlobFilter", "events_*.csv")
        .option("maxFilesPerTrigger", str(cfg.max_files_per_trigger))
    )
    if cfg.archive_dir:
        reader = reader.option("cleanSource", "archive").option("sourceArchiveDir", cfg.archive_dir)
    raw = reader.load(cfg.landing).select(
        "value",
        F.col("_metadata.file_path").alias("path"),
        F.col("_metadata.file_modification_time").alias("landed_at"),
    )

    from pyspark.sql.streaming import StreamingQueryListener

    class Progress(StreamingQueryListener):
        """One JSON line per trigger: where the time went (listing = latestOffset)."""

        def onQueryStarted(self, e):
            pass

        def onQueryIdle(self, e):
            pass

        def onQueryTerminated(self, e):
            log("query_terminated", error=str(e.exception)[:500] if e.exception else None)

        def onQueryProgress(self, e):
            p = e.progress
            if p.numInputRows or p.batchId % 12 == 0:  # every data batch, plus ~1/min when idle
                log(
                    "progress",
                    batch_id=p.batchId,
                    input_files_rows=p.numInputRows,
                    duration_ms=dict(p.durationMs),
                )

    spark.streams.addListener(Progress())

    q = (
        raw.writeStream.queryName(cfg.query_name)
        .foreachBatch(make_batch_fn(spark, cfg))
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=f"{cfg.trigger_seconds:g} seconds")
        .start()
    )
    log(
        "query_started",
        query=cfg.query_name,
        checkpoint=checkpoint,
        landing=cfg.landing,
        trigger_s=cfg.trigger_seconds,
        max_files_per_trigger=cfg.max_files_per_trigger,
        scoreboards=[sp["table"] for sp in cfg.scoreboard_specs],
        archive_dir=cfg.archive_dir or None,
    )
    q.awaitTermination()


if __name__ == "__main__":
    main()
