"""
batch_writer.py - the PostgreSQL side of a micro-batch, shared by the Spark job
(spark_ingester.py) and the no-Spark baseline (python_ingester.py), so the two are
compared on exactly the same write path. No Spark import.

Credentials: psycopg reads PG* environment variables; nothing here handles a
password.
"""

from __future__ import annotations

import datetime as dt
import json

import psycopg

import scoreboard as SB

UTC = dt.timezone.utc


def log(event: str, **kw):
    kw = {"ts": dt.datetime.now(UTC).isoformat(timespec="milliseconds"), "event": event, **kw}
    print(json.dumps(kw, default=str), flush=True)


# ------------------------------------------------------------------ database
class Db:
    """One long-lived connection. PG* environment variables only."""

    def __init__(self):
        self.conn = None

    def get(self):
        if self.conn is None or self.conn.closed:
            self.conn = psycopg.connect(application_name="kloudkart_stream")
            self.conn.execute("SET TIME ZONE 'UTC'")
            self.conn.commit()
        return self.conn

    def reset(self):
        try:
            if self.conn is not None:
                self.conn.close()
        finally:
            self.conn = None


DB = Db()

VALID_COLS = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "product_known",
    "category",
    "event_type",
    "quantity",
    "unit_price_ghs",
    "price_raw",
    "currency_raw",
    "device",
    "city",
    "ab_variant",
    "source_file",
    "source_line",
    "landed_at",
]


def _ts(v):
    """Spark gives naive datetimes in the session zone (UTC): make them aware."""
    return v.replace(tzinfo=UTC) if isinstance(v, dt.datetime) and v.tzinfo is None else v


def write_batch(conn, cfg, batch_id, files, valid, quarantined, started_at):
    """Everything for one micro-batch, in one transaction. Returns a summary,
    or None when the ledger says this batch was already committed."""
    qn = cfg.query_name
    with conn.transaction():
        cur = conn.cursor()
        # one writer per query, even if a zombie job is still alive
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (qn,))
        cur.execute("SELECT 1 FROM batch_ledger WHERE query_name=%s AND batch_id=%s", (qn, batch_id))
        if cur.fetchone():
            return None

        cur.execute("CREATE TEMP TABLE stage_valid (LIKE raw_events INCLUDING DEFAULTS) ON COMMIT DROP")
        cur.execute("ALTER TABLE stage_valid DROP COLUMN event_date, DROP COLUMN ingested_at")
        with cur.copy(f"COPY stage_valid ({', '.join(VALID_COLS)}, query_name, batch_id) FROM STDIN") as cp:
            for r in valid:
                cp.write_row([_ts(r[c]) for c in VALID_COLS] + [qn, batch_id])

        # first arrival wins, deterministically: earliest landed, file, line
        cur.execute(
            "CREATE TEMP TABLE ins (source_file text, category text, event_time timestamptz, "
            "city text, device text) ON COMMIT DROP"
        )
        cur.execute(f"""
            WITH i AS (
                INSERT INTO raw_events ({", ".join(VALID_COLS)}, query_name, batch_id)
                SELECT DISTINCT ON (event_id) {", ".join(VALID_COLS)}, query_name, batch_id
                FROM stage_valid
                ORDER BY event_id, landed_at, source_file, source_line
                ON CONFLICT (event_id) DO NOTHING
                RETURNING source_file, category, event_time, city, device)
            INSERT INTO ins SELECT * FROM i""")

        cur.execute("""CREATE TEMP TABLE stage_q (source_file text, source_line int, reason text,
                       raw_line text, event_id_raw text, landed_at timestamptz) ON COMMIT DROP""")
        with cur.copy("COPY stage_q FROM STDIN") as cp:
            for r in quarantined:
                cp.write_row(
                    [
                        r["source_file"],
                        r["source_line"],
                        r["reason"],
                        r["line"],
                        r["event_id"],
                        _ts(r["landed_at"]),
                    ]
                )
        cur.execute(
            """INSERT INTO quarantine (source_file, source_line, reason, raw_line,
                              event_id_raw, landed_at, query_name, batch_id)
                       SELECT source_file, source_line, reason, raw_line, event_id_raw,
                              landed_at, %s, %s FROM stage_q
                       ON CONFLICT (source_file, source_line) DO NOTHING""",
            (qn, batch_id),
        )

        # scoreboard: recompute every touched window from raw_events
        windows = sum(SB.refresh(cur, spec, "ins") for spec in cfg.scoreboard_specs)

        cur.execute("SELECT source_file, count(*) FROM ins GROUP BY 1")
        inserted_by_file = dict(cur.fetchall())
        n_ins = sum(inserted_by_file.values())

        # per-file latency + row accounting; committed_at stamped last
        cur.execute("SELECT clock_timestamp()")
        now_db = cur.fetchone()[0]  # placeholder; re-stamped just below
        with cur.copy("""COPY file_ingest_log (query_name, source_file, batch_id, landed_at,
                         committed_at, physical_lines, header_lines, data_rows, inserted,
                         duplicates, quarantined) FROM STDIN""") as cp:
            for f in files:
                ins_n = inserted_by_file.get(f["source_file"], 0)
                cp.write_row(
                    [
                        qn,
                        f["source_file"],
                        batch_id,
                        _ts(f["landed_at"]),
                        now_db,
                        f["physical"],
                        f["header"],
                        f["data"],
                        ins_n,
                        f["valid"] - ins_n,
                        f["quarantined"],
                    ]
                )
        cur.execute(
            """UPDATE file_ingest_log SET committed_at = clock_timestamp()
                       WHERE query_name=%s AND batch_id=%s""",
            (qn, batch_id),
        )
        cur.execute(
            """INSERT INTO batch_ledger (query_name, batch_id, files, data_rows, inserted,
                              duplicates, quarantined, windows_touched, started_at, committed_at)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s, clock_timestamp())""",
            (
                qn,
                batch_id,
                len(files),
                len(valid) + len(quarantined),
                n_ins,
                len(valid) - n_ins,
                len(quarantined),
                windows,
                started_at,
            ),
        )
    return {"inserted": n_ins, "duplicates": len(valid) - n_ins, "windows": windows}
