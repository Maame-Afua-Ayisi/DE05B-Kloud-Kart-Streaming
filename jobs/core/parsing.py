"""
parsing.py - the single definition of how a raw feed line becomes a clean event
or a quarantine row.

Used by:
  * reconcile.py and python_ingester.py (plain Python, these functions directly)
  * spark_ingester.py (Spark SQL expressions that mirror these rules 1:1; see
    spark_parse() at the bottom - kept in this file so the two definitions sit
    side by side and are reviewed together)

No credentials, no I/O, no Spark import at module level.
"""

from __future__ import annotations

import csv
import datetime as dt
import re
from dataclasses import dataclass, field
from typing import Optional

HEADER = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]
N_COLS = len(HEADER)  # 12; a 13th column (ab_variant) is tolerated

CATALOGUE_MIN, CATALOGUE_MAX = 9001, 9026

CANONICAL_CATEGORIES = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}

EVENT_TYPES = {
    "view": "view",
    "page_view": "view",
    "product_view": "view",
    "add_to_cart": "add_to_cart",
    "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    # checkout is the order-confirmation event: same funnel stage as purchase,
    # follows an add_to_cart in the same session, carries quantity + price.
    "purchase": "purchase",
    "checkout": "purchase",
}

# quarantine reasons (stable strings: they are stored in PostgreSQL)
Q_TRUNCATED = "truncated_row"
Q_TOO_MANY = "too_many_fields"
Q_BAD_ID = "bad_event_id"
Q_BAD_TS = "bad_timestamp"
Q_BAD_TYPE = "unknown_event_type"
Q_BAD_CAT = "unknown_category"
Q_BAD_QTY = "purchase_bad_quantity"
Q_BAD_PRICE = "purchase_unpriceable"

RE_EVENT_ID = re.compile(r"^e-[0-9a-f]{13}$")
RE_TS_PLAIN = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
RE_TS_ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00$")
RE_TS_EPOCH_MS = re.compile(r"^\d{13}$")
RE_TS_DAYFIRST = re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")
RE_PRICE = re.compile(r"^\d+\.\d{2}$")  # GHS, 2 decimals
RE_PESEWAS = re.compile(r"^\d+$")  # GHp, integer pesewas
RE_INT = re.compile(r"^-?\d+$")


@dataclass
class Parsed:
    ok: bool
    reason: Optional[str] = None
    event: dict = field(default_factory=dict)


def is_header(line: str) -> bool:
    return line.startswith("event_id,")


def split_line(line: str) -> list[str]:
    """CSV-aware split: 'Accra, Greater Accra' is one quoted field."""
    return next(csv.reader([line]), [])


def parse_ts(s: str) -> Optional[dt.datetime]:
    """Event times are UTC. Returns a naive UTC datetime or None."""
    s = s.strip()
    try:
        if RE_TS_PLAIN.match(s):
            return dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
        if RE_TS_ISO.match(s):
            return dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S")
        if RE_TS_EPOCH_MS.match(s):
            return dt.datetime.fromtimestamp(int(s) / 1000, dt.timezone.utc).replace(tzinfo=None)
        if RE_TS_DAYFIRST.match(s):  # DD/MM/YYYY HH:MM, day first
            return dt.datetime.strptime(s, "%d/%m/%Y %H:%M")
    except ValueError:  # e.g. 2026-13-45 99:99:99
        return None
    return None  # '', not_a_date, 0000-00-00...


def norm_event_type(s: str) -> Optional[str]:
    return EVENT_TYPES.get(s.strip().lower())


def norm_category(s: str) -> Optional[str]:
    k = re.sub(r"\s+", " ", s.strip().lower().replace("&", "and"))
    return CANONICAL_CATEGORIES.get(k)


def norm_city(s: str) -> Optional[str]:
    c = s.split(",")[0].strip()  # 'Accra, Greater Accra' -> 'Accra'
    return c or None


def parse_price(price: str, currency: str) -> Optional[float]:
    """GHS amount, or None when it can't be valued safely.
    'GHS 240.00' / '1,240.00' are NOT repaired: in the feed they're fixed
    literals unrelated to the product's real price (see data_findings.md)."""
    p, c = price.strip(), currency.strip()
    if c == "GHS" and RE_PRICE.match(p):
        return float(p)
    if c == "GHp" and RE_PESEWAS.match(p):
        return int(p) / 100.0
    return None


def parse_fields(f: list[str]) -> Parsed:
    if len(f) < N_COLS:
        return Parsed(False, Q_TRUNCATED)
    if len(f) > N_COLS + 1:
        return Parsed(False, Q_TOO_MANY)
    (eid, ts, sid, cid, pid, cat, etype, qty, price, cur, dev, city) = f[:N_COLS]

    if not RE_EVENT_ID.match(eid.strip()):
        return Parsed(False, Q_BAD_ID)
    t = parse_ts(ts)
    if t is None:
        return Parsed(False, Q_BAD_TS)
    et = norm_event_type(etype)
    if et is None:
        return Parsed(False, Q_BAD_TYPE)
    c = norm_category(cat)
    if c is None:
        return Parsed(False, Q_BAD_CAT)
    # Rule: identity, time, type and category are needed by every row. Quantity
    # and price are value fields; only a purchase is valued (units, revenue,
    # Finance), so only a purchase is quarantined when they're unusable. A
    # view / cart add with a bad quantity or price still happened and still
    # counts; the bad field is stored as NULL and flagged.
    q = qty.strip()
    q_ok = bool(RE_INT.match(q)) and int(q) > 0
    if not q_ok and et == "purchase":
        return Parsed(False, Q_BAD_QTY)
    gh = parse_price(price, cur)
    if gh is None and et == "purchase":
        return Parsed(False, Q_BAD_PRICE)

    pid_s = pid.strip()
    pid_i = int(pid_s) if RE_INT.match(pid_s) else None
    return Parsed(
        True,
        None,
        {
            "event_id": eid.strip(),
            "event_time": t,
            "session_id": sid.strip() or None,
            "customer_id": cid.strip() or None,
            "product_id": pid_i,
            "product_known": pid_i is not None and CATALOGUE_MIN <= pid_i <= CATALOGUE_MAX,
            "category": c,
            "event_type": et,
            "quantity": int(q) if q_ok else None,
            "quantity_raw": qty,
            "unit_price_ghs": gh,
            "price_raw": price,
            "currency_raw": cur,
            "device": dev.strip() or None,
            "city": norm_city(city),
            "ab_variant": (f[N_COLS].strip() or None) if len(f) > N_COLS else None,
        },
    )


def parse_line(line: str) -> Parsed:
    return parse_fields(split_line(line))


# ============================================================================
# Spark mirror of the rules above. Same order, same patterns, same outputs.
# reconcile.py (plain Python, functions above) checks the job's output against
# these rules on every run, so any drift between the two shows up as a FAIL.
# ============================================================================
# CSV-aware comma: a comma followed by an even number of quotes to end of line
_SPLIT_OUTSIDE_QUOTES = r',(?=(?:[^"]*"[^"]*")*[^"]*$)'


def spark_parse(lines):
    """lines: DataFrame(source_file, landed_at, line_no, line) with header and
    empty lines already removed. Returns it plus nfields, reason (NULL = valid)
    and the clean event columns, using only built-in Spark SQL (no UDF)."""
    from pyspark.sql import functions as F

    def fld(i):  # i-th CSV field, '' when absent (from_csv gives NULL)
        return F.coalesce(F.col("f").getItem(f"c{i}"), F.lit(""))

    schema = ", ".join(f"c{i} STRING" for i in range(N_COLS + 1))
    df = lines.withColumn("f", F.from_csv("line", schema, {"mode": "PERMISSIVE"})).withColumn(
        "nfields", F.size(F.split("line", _SPLIT_OUTSIDE_QUOTES, -1))
    )

    eid = F.trim(fld(0))
    ts = F.trim(fld(1))
    ev_time = (
        F.when(
            ts.rlike(RE_TS_PLAIN.pattern),
            F.expr("try_to_timestamp(trim(coalesce(f.c1,'')), 'yyyy-MM-dd HH:mm:ss')"),
        )
        .when(
            ts.rlike(RE_TS_ISO.pattern),
            F.expr("try_to_timestamp(substr(trim(coalesce(f.c1,'')), 1, 19), \"yyyy-MM-dd'T'HH:mm:ss\")"),
        )
        .when(
            ts.rlike(RE_TS_EPOCH_MS.pattern),
            F.expr("timestamp_millis(cast(trim(coalesce(f.c1,'')) AS BIGINT))"),
        )
        .when(
            ts.rlike(RE_TS_DAYFIRST.pattern),
            F.expr("try_to_timestamp(trim(coalesce(f.c1,'')), 'dd/MM/yyyy HH:mm')"),
        )
    )
    et_key = F.lower(F.trim(fld(6)))
    et = F.lit(None).cast("string")
    for k, v in EVENT_TYPES.items():
        et = F.when(et_key == k, F.lit(v)).otherwise(et)
    cat_key = F.regexp_replace(F.replace(F.lower(F.trim(fld(5))), F.lit("&"), F.lit("and")), r"\s+", " ")
    cat = F.lit(None).cast("string")
    for k, v in CANONICAL_CATEGORIES.items():
        cat = F.when(cat_key == k, F.lit(v)).otherwise(cat)
    q = F.trim(fld(7))
    q_ok = q.rlike(RE_INT.pattern) & (F.expr("try_cast(trim(coalesce(f.c7,'')) AS BIGINT)") > 0)
    p, cur = F.trim(fld(8)), F.trim(fld(9))
    price = F.when((cur == "GHS") & p.rlike(RE_PRICE.pattern), p.cast("decimal(14,2)")).when(
        (cur == "GHp") & p.rlike(RE_PESEWAS.pattern), (p.cast("decimal(18,0)") / 100).cast("decimal(14,2)")
    )
    pid_s = F.trim(fld(4))
    pid = F.when(pid_s.rlike(RE_INT.pattern), F.expr("try_cast(trim(coalesce(f.c4,'')) AS INT)"))

    df = (
        df.withColumn("event_id", eid)
        .withColumn("event_time", ev_time)
        .withColumn("event_type", et)
        .withColumn("category", cat)
        .withColumn("q_ok", q_ok)
        .withColumn("unit_price_ghs", price)
    )
    reason = (
        F.when(F.col("nfields") < N_COLS, F.lit(Q_TRUNCATED))
        .when(F.col("nfields") > N_COLS + 1, F.lit(Q_TOO_MANY))
        .when(~F.col("event_id").rlike(RE_EVENT_ID.pattern), F.lit(Q_BAD_ID))
        .when(F.col("event_time").isNull(), F.lit(Q_BAD_TS))
        .when(F.col("event_type").isNull(), F.lit(Q_BAD_TYPE))
        .when(F.col("category").isNull(), F.lit(Q_BAD_CAT))
        .when((F.col("event_type") == "purchase") & ~F.col("q_ok"), F.lit(Q_BAD_QTY))
        .when((F.col("event_type") == "purchase") & F.col("unit_price_ghs").isNull(), F.lit(Q_BAD_PRICE))
    )

    def nz(c):
        return F.when(F.trim(c) != "", F.trim(c))

    return (
        df.withColumn("reason", reason)
        .withColumn("session_id", nz(fld(2)))
        .withColumn("customer_id", nz(fld(3)))
        .withColumn("product_id", pid)
        .withColumn("product_known", F.coalesce(pid.between(CATALOGUE_MIN, CATALOGUE_MAX), F.lit(False)))
        .withColumn("quantity", F.when(F.col("q_ok"), q.cast("int")))
        .withColumn("price_raw", fld(8))
        .withColumn("currency_raw", fld(9))
        .withColumn("device", nz(fld(10)))
        .withColumn("city", nz(F.split(fld(11), ",").getItem(0)))
        .withColumn("ab_variant", F.when(F.col("nfields") > N_COLS, nz(fld(N_COLS))))
        .drop("f", "q_ok")
    )
