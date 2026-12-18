"""
scoreboard.py - scoreboard definitions and the SQL that maintains them.

A scoreboard row is a pure function of raw_events: for each touched
(window, category[, extra dims]) the row is RECOMPUTED from raw_events and
upserted. So it is:
  * duplicate-safe by construction: raw_events holds each event_id once, and
    re-running a refresh gives the same numbers;
  * self-correcting for late data: a late event re-computes its old window;
  * rebuildable at any time from raw_events (backfill / Drill 2).

A new aggregation (Drill 2) is a new SPECS entry with its own table, never an
in-place change of an existing one.
"""

from __future__ import annotations

SPECS = {
    # v1: 1-minute event-time windows per category
    "v1": {"table": "scoreboard_minute", "window": "1 minute", "dims": []},
}


# Drill 2: a new definition can be given on the command line without editing
# this file:  "<table>:<window>:<dim>+<dim>"  e.g. "scoreboard_5min:5 minutes:"
# or "scoreboard_minute_city:1 minute:city".
def get(spec: str) -> dict:
    if spec in SPECS:
        return SPECS[spec]
    try:
        table, window, dims = spec.split(":")
    except ValueError:
        raise SystemExit(
            f"unknown scoreboard {spec!r}: use a name from {sorted(SPECS)} or table:window:dim+dim"
        ) from None
    dims = [d for d in dims.split("+") if d]
    bad = [d for d in dims if d not in DIM_EXPR]
    n, unit = window.split()
    if bad or not table.isidentifier() or not n.isdigit() or unit.rstrip("s") not in ("minute", "hour"):
        raise SystemExit(f"bad scoreboard spec {spec!r} (dims allowed: {sorted(DIM_EXPR)})")
    return {"table": table, "window": f"{int(n)} {unit}", "dims": dims}


# extra grouping columns a later version may use: name -> expression on raw_events
DIM_EXPR = {
    "city": "coalesce(city, '(none)')",
    "device": "coalesce(device, '(none)')",
}

_MEASURES = """
    count(*) FILTER (WHERE r.event_type = 'view')                               AS views,
    count(*) FILTER (WHERE r.event_type = 'add_to_cart')                        AS add_to_carts,
    count(*) FILTER (WHERE r.event_type = 'purchase')                           AS purchases,
    coalesce(sum(r.quantity) FILTER (WHERE r.event_type = 'purchase'), 0)       AS units,
    coalesce(sum(r.quantity * r.unit_price_ghs)
             FILTER (WHERE r.event_type = 'purchase'), 0)                       AS revenue_ghs"""


def _parts(spec):
    dims = spec["dims"]
    w = f"date_bin(interval '{spec['window']}', {{a}}event_time, timestamptz '2000-01-01')"
    return dims, w


def ddl(spec) -> str:
    dims = spec["dims"]
    dim_cols = "".join(f"    {d} text NOT NULL,\n" for d in dims)
    pk = ", ".join(["category", "window_start"] + dims)
    return f"""CREATE TABLE IF NOT EXISTS {spec["table"]} (
    category        text        NOT NULL,
    window_start    timestamptz NOT NULL,
{dim_cols}    views           integer     NOT NULL,
    add_to_carts    integer     NOT NULL,
    purchases       integer     NOT NULL,
    units           integer     NOT NULL,
    revenue_ghs     numeric(14,2) NOT NULL,
    updated_at      timestamptz NOT NULL,
    PRIMARY KEY ({pk})
);"""


def _upsert_sql(spec, touched_sql: str) -> str:
    dims, w = _parts(spec)
    dcols = "".join(f", {d}" for d in dims)
    t_dims = "".join(f", t.{d}" for d in dims)
    join_dims = "".join(f" AND {DIM_EXPR[d].replace(d, 'r.' + d, 1)} = t.{d}" for d in dims)
    sets = ", ".join(
        f"{c} = EXCLUDED.{c}"
        for c in ("views", "add_to_carts", "purchases", "units", "revenue_ghs", "updated_at")
    )
    return f"""
WITH touched AS ({touched_sql})
INSERT INTO {spec["table"]} (category, window_start{dcols}, views, add_to_carts, purchases,
                             units, revenue_ghs, updated_at)
SELECT t.category, t.w{t_dims}, {_MEASURES}, clock_timestamp()
FROM touched t
JOIN raw_events r
  ON r.category = t.category
 AND r.event_time >= t.w AND r.event_time < t.w + interval '{spec["window"]}'{join_dims}
GROUP BY t.category, t.w{t_dims}
ON CONFLICT (category, window_start{dcols}) DO UPDATE SET {sets}"""


def refresh(cur, spec, inserted_table: str) -> int:
    """Recompute every window touched by the rows in inserted_table
    (columns: category, event_time, city, device). Returns windows upserted."""
    dims, w = _parts(spec)
    dsel = "".join(f", {DIM_EXPR[d]} AS {d}" for d in dims)
    touched = f"SELECT DISTINCT category, {w.format(a='')} AS w{dsel} FROM {inserted_table}"
    cur.execute(_upsert_sql(spec, touched))
    return cur.rowcount


def backfill_sql(spec, where: str = "TRUE") -> str:
    """Rebuild a scoreboard from raw_events for the rows matching `where`
    (e.g. "event_date = current_date"). Idempotent."""
    dims, w = _parts(spec)
    dsel = "".join(f", {DIM_EXPR[d]} AS {d}" for d in dims)
    touched = f"SELECT DISTINCT category, {w.format(a='')} AS w{dsel} FROM raw_events WHERE {where}"
    return _upsert_sql(spec, touched)
