"""
parsing.py - the single definition of how a raw feed line becomes a clean event
or a quarantine row.

Used by:
  * reconcile.py and simple_ingester.py (plain Python, these functions directly)
  * stream_job.py (Spark SQL expressions that mirror these rules 1:1; see
    spark_rules() at the bottom - kept in this file so the two definitions sit
    side by side and are reviewed together)

No credentials, no I/O, no Spark import at module level.
"""
from __future__ import annotations

import csv
import datetime as dt
import re
from dataclasses import dataclass, field
from typing import Optional

HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]
N_COLS = len(HEADER)          # 12; a 13th column (ab_variant) is tolerated

CATALOGUE_MIN, CATALOGUE_MAX = 9001, 9026

CANONICAL_CATEGORIES = {
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}

EVENT_TYPES = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "add_to_cart", "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    # checkout is the order-confirmation event: same funnel stage as purchase,
    # follows an add_to_cart in the same session, carries quantity + price.
    "purchase": "purchase", "checkout": "purchase",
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
RE_PRICE = re.compile(r"^\d+\.\d{2}$")      # GHS, 2 decimals
RE_PESEWAS = re.compile(r"^\d+$")           # GHp, integer pesewas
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
            return dt.datetime.fromtimestamp(int(s) / 1000, dt.timezone.utc
                                             ).replace(tzinfo=None)
        if RE_TS_DAYFIRST.match(s):          # DD/MM/YYYY HH:MM, day first
            return dt.datetime.strptime(s, "%d/%m/%Y %H:%M")
    except ValueError:                        # e.g. 2026-13-45 99:99:99
        return None
    return None                               # '', not_a_date, 0000-00-00...


def norm_event_type(s: str) -> Optional[str]:
    return EVENT_TYPES.get(s.strip().lower())


def norm_category(s: str) -> Optional[str]:
    k = re.sub(r"\s+", " ", s.strip().lower().replace("&", "and"))
    return CANONICAL_CATEGORIES.get(k)


def norm_city(s: str) -> Optional[str]:
    c = s.split(",")[0].strip()          # 'Accra, Greater Accra' -> 'Accra'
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
    return Parsed(True, None, {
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
    })


def parse_line(line: str) -> Parsed:
    return parse_fields(split_line(line))
