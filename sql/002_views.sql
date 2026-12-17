-- 002_views.sql: convenience views for the analyst. Idempotent.
-- Business day = UTC date (Africa/Accra is UTC+0, no daylight saving).

-- today's scoreboard, one row per category per minute
CREATE OR REPLACE VIEW scoreboard_today AS
SELECT category, window_start, views, add_to_carts, purchases, units, revenue_ghs, updated_at
FROM scoreboard_minute
WHERE window_start >= (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC');

-- today's totals and cart -> purchase conversion per category
CREATE OR REPLACE VIEW scoreboard_today_totals AS
SELECT category,
       sum(views)        AS views,
       sum(add_to_carts) AS add_to_carts,
       sum(purchases)    AS purchases,
       sum(units)        AS units,
       sum(revenue_ghs)  AS revenue_ghs,
       round(sum(purchases)::numeric / nullif(sum(add_to_carts), 0), 3) AS cart_to_purchase_rate,
       max(updated_at)   AS last_updated
FROM scoreboard_today
GROUP BY category;

-- rolling conversion over the last 15 minutes of event time, per category
CREATE OR REPLACE VIEW conversion_last_15min AS
SELECT category,
       sum(views) AS views, sum(add_to_carts) AS add_to_carts, sum(purchases) AS purchases,
       round(sum(purchases)::numeric / nullif(sum(add_to_carts), 0), 3) AS cart_to_purchase_rate
FROM scoreboard_minute
WHERE window_start >= now() - interval '15 minutes'
GROUP BY category;

-- daily purchase totals for the Finance match, with provisional / final status.
-- Day D is final at D+2 07:00 UTC: end of D + 30 h maximum lateness + 1 h margin.
CREATE OR REPLACE VIEW daily_purchases AS
SELECT event_date,
       count(*)                          AS purchases,
       sum(quantity)                     AS units,
       sum(quantity * unit_price_ghs)    AS revenue_ghs,
       CASE WHEN now() >= (event_date + 2)::timestamp AT TIME ZONE 'UTC' + interval '7 hours'
            THEN 'final' ELSE 'provisional' END AS status,
       max(ingested_at)                  AS last_event_ingested_at
FROM raw_events
WHERE event_type = 'purchase'
GROUP BY event_date;

-- quarantined purchase-like rows: the explained gap between our total and Finance's
CREATE OR REPLACE VIEW quarantine_summary AS
SELECT reason,
       count(*)                                      AS rows,
       count(DISTINCT line_md5)                      AS distinct_lines,
       count(*) FILTER (WHERE lower(raw_line) ~ ',(purchase|checkout),') AS purchase_like_rows,
       min(ingested_at) AS first_seen, max(ingested_at) AS last_seen
FROM quarantine
GROUP BY reason;

-- freshness: per file, landed -> queryable
CREATE OR REPLACE VIEW ingest_latency_recent AS
SELECT query_name, source_file, batch_id, landed_at, committed_at, latency_s, data_rows, inserted
FROM file_ingest_log
WHERE committed_at >= now() - interval '1 hour';

-- purchases that arrived after their day was declared final (D+2 07:00 UTC):
-- reported as corrections to that day, never silently added to another day
CREATE OR REPLACE VIEW late_corrections AS
SELECT event_date, event_id, event_time, ingested_at, category, quantity, unit_price_ghs,
       quantity * unit_price_ghs AS revenue_ghs, source_file
FROM raw_events
WHERE event_type = 'purchase'
  AND ingested_at > (event_date + 2)::timestamp AT TIME ZONE 'UTC' + interval '7 hours';
