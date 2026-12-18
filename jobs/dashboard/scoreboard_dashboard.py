#!/usr/bin/env python3
"""
scoreboard_dashboard.py - a read-only, auto-refreshing page over the live scoreboard.

    bash scripts/start_dashboard.sh        # then open http://localhost:8050

Serves two things on one port:
  /           dashboard.html (static; draws itself from /api/data every 5 s)
  /api/data   one JSON snapshot: today's totals per category, how far behind the
              numbers are (same measure as jobs/alerts/freshness_alert.py), how long
              since the last file arrived ("feed idle" after FEED_IDLE_S), the
              last 30 minutes of per-file delay and purchases per minute, and the most
              recent alert emails from the Mailpit inbox.

It only runs SELECTs, on a read-only transaction; it never writes. Credentials
come from the PG* environment only (psycopg reads them itself). The start script
publishes the port on 127.0.0.1, so the page is reachable from this machine only.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

UTC = dt.timezone.utc
HERE = Path(__file__).resolve().parent
LANDING = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
MAILPIT = os.environ.get("MAILPIT_API", "http://mailpit:8025")
TARGET_S = float(os.environ.get("FRESHNESS_TARGET_S", "30"))
PORT = int(os.environ.get("DASHBOARD_PORT", "8050"))
IDLE_S = float(
    os.environ.get("FEED_IDLE_S", "60")
)  # no new file for this long -> "feed idle" (feed normally sends one every 3 s)

_conn = None


def db():
    global _conn
    import psycopg

    if _conn is None or _conn.closed:
        _conn = psycopg.connect(application_name="kloudkart_dashboard", connect_timeout=5)
        _conn.read_only = True
        _conn.autocommit = True
    return _conn


def rows(cur, sql, args=()):
    cur.execute(sql, args)
    cols = [c.name for c in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def landed_files():
    out = {}
    for p in LANDING.glob("events_*.csv"):  # dot-files (.partial) are not landed yet
        try:
            out[p.name] = dt.datetime.fromtimestamp(p.stat().st_mtime, UTC)
        except FileNotFoundError:
            pass
    return out


def mail(limit=8):
    try:
        with urllib.request.urlopen(f"{MAILPIT}/api/v1/messages?limit={limit}", timeout=3) as r:
            msgs = json.load(r).get("messages", [])
        return {
            "ok": True,
            "messages": [{"subject": m.get("Subject", ""), "at": m.get("Created", "")} for m in msgs],
        }
    except Exception as e:  # the inbox being down must not blank the page
        return {"ok": False, "error": type(e).__name__, "messages": []}


def snapshot():
    t = dt.datetime.now(UTC)
    out = {"generated_at": t.isoformat(), "target_s": TARGET_S}
    try:
        cur = db().cursor()
        out["categories"] = rows(
            cur, "SELECT * FROM scoreboard_today_totals ORDER BY revenue_ghs DESC NULLS LAST"
        )

        files = landed_files()
        cur.execute("SELECT source_file FROM file_ingest_log WHERE source_file = ANY(%s)", (list(files),))
        done = {r[0] for r in cur.fetchall()}
        pending = [m for n, m in files.items() if n not in done]
        oldest_pending = max(((t - m).total_seconds() for m in pending), default=0.0)
        cur.execute(
            "SELECT coalesce(max(latency_s), 0) FROM file_ingest_log WHERE committed_at > now() - interval '15 seconds'"
        )
        recent_worst = float(cur.fetchone()[0])
        cur.execute("SELECT max(committed_at) FROM batch_ledger")
        last_batch = cur.fetchone()[0]
        # newest file to arrive: landing time the job recorded for loaded files (the archive
        # re-stamps mtimes, so not the archive), or the mtime of a file still waiting in landing/
        cur.execute("SELECT max(landed_at) FROM file_ingest_log")
        last_landed = max([m for m in (cur.fetchone()[0], *pending) if m is not None], default=None)
        out["freshness"] = {
            "behind_s": round(max(oldest_pending, recent_worst), 1),
            "pending_files": len(pending),
            "last_batch_at": last_batch.isoformat() if last_batch else None,
            "last_file_at": last_landed.isoformat() if last_landed else None,
            "since_last_file_s": round((t - last_landed).total_seconds(), 1) if last_landed else None,
            "idle_after_s": IDLE_S,
        }

        out["file_delay"] = rows(
            cur,
            """
            SELECT committed_at AS t, round(latency_s::numeric, 1) AS delay_s, source_file AS file, query_name
            FROM file_ingest_log WHERE committed_at >= now() - interval '30 minutes'
            ORDER BY committed_at""",
        )
        out["purchases_per_min"] = rows(
            cur,
            """
            SELECT window_start AS t, sum(purchases) AS purchases, sum(revenue_ghs) AS revenue_ghs
            FROM scoreboard_minute WHERE window_start >= date_trunc('minute', now()) - interval '29 minutes'
            GROUP BY window_start ORDER BY window_start""",
        )
        out["db_ok"] = True
    except Exception as e:
        global _conn
        _conn = None
        out["db_ok"] = False
        out["db_error"] = type(e).__name__  # never the message: it could echo connection details
    out["alerts"] = mail()
    return out


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body: bytes, ctype: str):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/" or self.path.startswith("/?"):
            self._send(200, (HERE / "dashboard.html").read_bytes(), "text/html; charset=utf-8")
        elif self.path.startswith("/api/data"):
            self._send(200, json.dumps(snapshot(), default=str).encode(), "application/json")
        else:
            self._send(404, b"not found", "text/plain")

    def log_message(self, *a):  # quiet: one request every 5 s per open tab
        pass


if __name__ == "__main__":
    print(json.dumps({"event": "dashboard_started", "port": PORT}), flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
