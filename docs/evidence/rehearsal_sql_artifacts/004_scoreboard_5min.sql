-- Drill 2 (v2): scoreboard_5min:5 minutes:
CREATE TABLE IF NOT EXISTS scoreboard_5min (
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
