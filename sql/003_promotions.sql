-- 003_promotions.sql: promotion calendar read by jobs/alerts/conversion_alert.py
-- (docs/improvement.md). The marketing team adds a row per category per promotion;
-- the "carts not converting" email then says which promotion is running.
CREATE TABLE IF NOT EXISTS promotions (
    name       text        NOT NULL,
    category   text        NOT NULL,
    starts_at  timestamptz NOT NULL,
    ends_at    timestamptz NOT NULL,
    PRIMARY KEY (name, category)
);
