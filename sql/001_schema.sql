-- 001_schema.sql: every table and view the streaming job writes or reads.
-- Idempotent: safe to run again (IF NOT EXISTS / CREATE OR REPLACE).
-- Times are timestamptz; the business day is the UTC date (Africa/Accra = UTC+0).

SET client_min_messages = warning;

-- ---------------------------------------------------------------- raw events
-- One row per distinct event_id, ever. The primary key is the global
-- duplicate filter: exact copies, re-sent ids, replayed files and late
-- re-sends from any point in history all hit ON CONFLICT DO NOTHING.
CREATE TABLE IF NOT EXISTS raw_events (
    event_id        text        PRIMARY KEY,
    event_time      timestamptz NOT NULL,
    event_date      date        GENERATED ALWAYS AS ((event_time AT TIME ZONE 'UTC')::date) STORED,
    session_id      text,
    customer_id     text,                       -- NULL = guest shopper
    product_id      integer,                    -- NULL when blank in the feed
    product_known   boolean     NOT NULL,       -- inside the 9001-9026 catalogue
    category        text        NOT NULL,
    event_type      text        NOT NULL CHECK (event_type IN ('view','add_to_cart','purchase')),
    quantity        integer     CHECK (quantity > 0),       -- NULL only for non-purchases
    unit_price_ghs  numeric(12,2),                          -- NULL only for non-purchases
    price_raw       text,
    currency_raw    text,
    device          text,
    city            text,
    ab_variant      text,
    source_file     text        NOT NULL,
    source_line     integer     NOT NULL,
    landed_at       timestamptz NOT NULL,       -- file modification time
    query_name      text        NOT NULL,
    batch_id        bigint      NOT NULL,
    ingested_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT purchase_is_valued CHECK (
        event_type <> 'purchase' OR (quantity IS NOT NULL AND unit_price_ghs IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS raw_events_cat_time ON raw_events (category, event_time);
CREATE INDEX IF NOT EXISTS raw_events_date_type ON raw_events (event_date, event_type);
CREATE INDEX IF NOT EXISTS raw_events_batch ON raw_events (query_name, batch_id);

-- ---------------------------------------------------------------- quarantine
-- Malformed rows are kept, never dropped. Keyed on the physical line, so a
-- re-processed batch can't add a second copy; line_md5 lets a report count
-- distinct bad lines when a replayed file repeats them under a new name.
CREATE TABLE IF NOT EXISTS quarantine (
    source_file     text        NOT NULL,
    source_line     integer     NOT NULL,
    reason          text        NOT NULL,
    raw_line        text        NOT NULL,
    line_md5        text        GENERATED ALWAYS AS (md5(raw_line)) STORED,
    event_id_raw    text,
    landed_at       timestamptz NOT NULL,
    query_name      text        NOT NULL,
    batch_id        bigint      NOT NULL,
    ingested_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_file, source_line)
);
CREATE INDEX IF NOT EXISTS quarantine_reason ON quarantine (reason);

-- ---------------------------------------------------------------- batch ledger
-- One row per committed micro-batch, written in the same transaction as the
-- data. If Spark re-runs batch N after a crash, the row is already here and
-- the whole batch is skipped (or, if the crash was before commit, nothing of
-- batch N exists and it runs in full).
CREATE TABLE IF NOT EXISTS batch_ledger (
    query_name      text        NOT NULL,
    batch_id        bigint      NOT NULL,
    files           integer     NOT NULL,
    data_rows       integer     NOT NULL,
    inserted        integer     NOT NULL,
    duplicates      integer     NOT NULL,
    quarantined     integer     NOT NULL,
    windows_touched integer     NOT NULL,
    started_at      timestamptz NOT NULL,
    committed_at    timestamptz NOT NULL,
    PRIMARY KEY (query_name, batch_id)
);

-- ---------------------------------------------------------------- ingest log
-- One row per landed file: the latency record (landed -> queryable) and the
-- per-file row accounting the reconciler and the freshness monitor use.
CREATE TABLE IF NOT EXISTS file_ingest_log (
    query_name      text        NOT NULL,
    source_file     text        NOT NULL,
    batch_id        bigint      NOT NULL,
    landed_at       timestamptz NOT NULL,
    committed_at    timestamptz NOT NULL,
    physical_lines  integer     NOT NULL,
    header_lines    integer     NOT NULL,
    data_rows       integer     NOT NULL,
    inserted        integer     NOT NULL,
    duplicates      integer     NOT NULL,
    quarantined     integer     NOT NULL,
    latency_s       double precision GENERATED ALWAYS AS
                        (extract(epoch FROM committed_at - landed_at)) STORED,
    PRIMARY KEY (query_name, source_file)
);
CREATE INDEX IF NOT EXISTS file_ingest_log_committed ON file_ingest_log (committed_at);

-- ---------------------------------------------------------------- scoreboard
-- 1-minute event-time windows per category. Rows are RECOMPUTED from
-- raw_events for every (category, minute) a batch touched, then upserted, so
-- the scoreboard is a pure function of raw_events: idempotent by
-- construction and self-correcting when a late event lands in an old window.
CREATE TABLE IF NOT EXISTS scoreboard_minute (
    category        text        NOT NULL,
    window_start    timestamptz NOT NULL,
    views           integer     NOT NULL,
    add_to_carts    integer     NOT NULL,
    purchases       integer     NOT NULL,
    units           integer     NOT NULL,
    revenue_ghs     numeric(14,2) NOT NULL,
    updated_at      timestamptz NOT NULL,
    PRIMARY KEY (category, window_start)
);
