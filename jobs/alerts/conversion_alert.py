#!/usr/bin/env python3
"""
conversion_alert.py - "shoppers are adding to cart but not buying" alert.

The improvement beyond the brief (docs/improvement.md). Last month's phone-accessories
flash sale: carts filled, checkouts didn't, and nobody saw it until the next
morning. This watches the live scoreboard and emails the moment a category's
cart -> purchase rate collapses against its own recent normal.

Every --interval seconds, per category, from scoreboard_minute (event time):
  recent   = purchases / add_to_carts over the last --window-min minutes
  baseline = the same rate over the --baseline-min minutes before that
  breach   = recent carts >= --min-carts  AND  recent < baseline * (1 - --drop)

Hysteresis (same shape as the freshness alert): FIRING after --fire-after
consecutive breaches, a reminder at most every --remind-every s, RESOLVED after
--clear-after healthy checks. A category with too few carts is "not enough
data", never a breach. If a row in `promotions` is active for the category,
the email says so (that's when it matters most).

    docker compose run -d --no-deps --name kloudkart_conversion spark \
        python3 -u /opt/kloudkart/jobs/alerts/conversion_alert.py
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import smtplib
import time
from email.message import EmailMessage

import psycopg

UTC = dt.timezone.utc

SQL = """
WITH b AS (SELECT now() AS t)
SELECT s.category,
       sum(s.add_to_carts) FILTER (WHERE s.window_start >= b.t - make_interval(mins => %(w)s))  AS carts_recent,
       sum(s.purchases)    FILTER (WHERE s.window_start >= b.t - make_interval(mins => %(w)s))  AS buys_recent,
       sum(s.add_to_carts) FILTER (WHERE s.window_start <  b.t - make_interval(mins => %(w)s))  AS carts_base,
       sum(s.purchases)    FILTER (WHERE s.window_start <  b.t - make_interval(mins => %(w)s))  AS buys_base,
       bool_or(p.category IS NOT NULL) AS promo_active,
       max(p.name) AS promo_name
FROM b
JOIN scoreboard_minute s
  ON s.window_start >= b.t - make_interval(mins => %(w)s + %(bl)s)
 AND s.window_start <= b.t
LEFT JOIN promotions p
  ON p.category = s.category AND b.t BETWEEN p.starts_at AND p.ends_at
GROUP BY s.category
ORDER BY s.category
"""

DDL = """CREATE TABLE IF NOT EXISTS promotions (
    name text NOT NULL, category text NOT NULL,
    starts_at timestamptz NOT NULL, ends_at timestamptz NOT NULL,
    PRIMARY KEY (name, category))"""


def log(event, **kw):
    print(
        json.dumps(
            {"ts": dt.datetime.now(UTC).isoformat(timespec="seconds"), "event": event, **kw}, default=str
        ),
        flush=True,
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=60)
    ap.add_argument("--window-min", type=int, default=10)
    ap.add_argument("--baseline-min", type=int, default=60)
    ap.add_argument("--min-carts", type=int, default=30)
    ap.add_argument(
        "--drop", type=float, default=0.5, help="fractional drop vs baseline that counts as a breach"
    )
    ap.add_argument("--fire-after", type=int, default=3)
    ap.add_argument("--clear-after", type=int, default=3)
    ap.add_argument("--remind-every", type=float, default=1800)
    ap.add_argument("--smtp-host", default=os.environ.get("SMTP_HOST", "mailpit"))
    ap.add_argument("--smtp-port", type=int, default=int(os.environ.get("SMTP_PORT", "1025")))
    ap.add_argument("--mail-to", default="promotions-team@kloudkart.example")
    a = ap.parse_args()

    conn = psycopg.connect(application_name="kloudkart_conversion", autocommit=True)
    conn.execute("SET TIME ZONE 'UTC'")
    conn.execute(DDL)
    st = {}  # category -> dict(state, breaches, healthy, fired_at, last_sent, worst)

    def send(subject, body):
        msg = EmailMessage()
        msg["From"], msg["To"], msg["Subject"] = "promo-watch@kloudkart.example", a.mail_to, subject
        msg.set_content(body)
        try:
            with smtplib.SMTP(a.smtp_host, a.smtp_port, timeout=10) as s:
                s.send_message(msg)
            log("email_sent", subject=subject)
        except (OSError, smtplib.SMTPException) as e:
            log("email_failed", subject=subject, error=str(e))

    log("conversion_watch_started", **vars(a))
    while True:
        t0 = time.time()
        try:
            rows = conn.execute(SQL, {"w": a.window_min, "bl": a.baseline_min}).fetchall()
        except psycopg.Error as e:
            log("db_error", error=str(e).splitlines()[0])
            time.sleep(a.interval)
            continue
        now = dt.datetime.now(UTC)
        for cat, cr, br, cb, bb, promo, promo_name in rows:
            cr, br, cb, bb = int(cr or 0), int(br or 0), int(cb or 0), int(bb or 0)
            s = st.setdefault(
                cat,
                {
                    "state": "OK",
                    "breaches": 0,
                    "healthy": 0,
                    "fired_at": None,
                    "last_sent": None,
                    "worst": None,
                },
            )
            recent = br / cr if cr else None
            base = bb / cb if cb >= a.min_carts else None
            enough = cr >= a.min_carts and base is not None
            breach = enough and recent < base * (1 - a.drop)
            if breach:
                s["breaches"] += 1
                s["healthy"] = 0
                s["worst"] = recent if s["worst"] is None else min(s["worst"], recent)
            else:
                s["healthy"] += 1
                s["breaches"] = 0
            pr = f" during promotion '{promo_name}'" if promo else ""
            detail = (
                f"{cat}{pr}: last {a.window_min} min {cr} cart adds -> {br} purchases "
                f"({(recent or 0):.0%}); the {a.baseline_min} min before: {cb} -> {bb} "
                f"({(base or 0):.0%})."
            )
            if s["state"] == "OK" and s["breaches"] >= a.fire_after:
                s.update(state="FIRING", fired_at=now, last_sent=now)
                send(
                    f"[Kloud Kart] PROMO WATCH: {cat} carts are not converting{pr}",
                    f"Shoppers are adding {cat} to cart but not buying.\n\n{detail}\n\n"
                    f"Checkout conversion has been at least {a.drop:.0%} below its recent normal for "
                    f"{a.fire_after} checks in a row.\n\nWho acts: the promotions lead for {cat}.\n"
                    f"First step: check the offer is showing at checkout (price, coupon, stock, "
                    f"delivery fee), then decide whether to deepen the discount.\n",
                )
            elif (
                s["state"] == "FIRING" and breach and (now - s["last_sent"]).total_seconds() >= a.remind_every
            ):
                s["last_sent"] = now
                send(f"[Kloud Kart] PROMO WATCH still firing: {cat}", detail)
            elif s["state"] == "FIRING" and s["healthy"] >= a.clear_after:
                send(
                    f"[Kloud Kart] PROMO WATCH RESOLVED: {cat} converting again",
                    f"{detail}\nFired at {s['fired_at']:%H:%M:%S} UTC, lasted "
                    f"{(now - s['fired_at']).total_seconds() / 60:.0f} min, worst rate {(s['worst'] or 0):.0%}.\n",
                )
                s.update(state="OK", fired_at=None, worst=None)
            log(
                "check",
                category=cat,
                state=s["state"],
                breach=breach,
                enough_data=enough,
                carts_recent=cr,
                buys_recent=br,
                rate_recent=round(recent, 3) if recent is not None else None,
                carts_base=cb,
                buys_base=bb,
                rate_base=round(base, 3) if base is not None else None,
                promo=bool(promo),
            )
        time.sleep(max(0.0, a.interval - (time.time() - t0)))


if __name__ == "__main__":
    main()
