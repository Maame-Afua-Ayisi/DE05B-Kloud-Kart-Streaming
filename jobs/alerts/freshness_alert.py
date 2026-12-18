#!/usr/bin/env python3
"""
freshness_alert.py - tells a person when shopper numbers stop being fresh.

A separate, small process: it does not run inside the streaming job, so it
keeps working when the job is dead or stuck. Every --interval seconds:

  freshness = max( age of the OLDEST landed file not yet committed,
                   worst landed->committed time among files committed since
                   the previous check )

  - nothing pending and nothing committed  -> 0 (fresh); a QUIET feed is not
    a staleness breach. It is tracked separately: after --quiet-after seconds
    without a new file, one "FEED QUIET" notice, then one "FEED RESUMED".
  - database unreachable -> a breach (freshness can't be shown, so it isn't
    assumed).

Hysteresis, so a flash sale doesn't spam anyone:
  FIRING    after --fire-after consecutive breaches (> --threshold s)
  reminder  at most every --remind-every s while still firing
  RESOLVED  after --clear-after consecutive healthy checks, with duration and peak

Alerts are emails (SMTP, no auth: the Mailpit catcher in this lab) plus a JSON
log line per check. Credentials: PG* environment only.

    bash scripts/start_freshness_alert.sh     # plain docker run, outside the spark service (see the script)
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import smtplib
import socket
import time
from email.message import EmailMessage
from pathlib import Path

UTC = dt.timezone.utc


def now():
    return dt.datetime.now(UTC)


def log(event, **kw):
    print(
        json.dumps({"ts": now().isoformat(timespec="seconds"), "event": event, **kw}, default=str), flush=True
    )


class Monitor:
    def __init__(self, a):
        self.a = a
        self.conn = None
        self.state = "OK"  # OK | FIRING
        self.breaches = 0
        self.healthy = 0
        self.fired_at = None
        self.last_sent = None
        self.peak = 0.0
        self.last_check = now()
        self.last_new_file = now()
        self.known_files = set()
        self.quiet = False

    # -------------------------------------------------------------- inputs
    def db(self):
        import psycopg

        if self.conn is None or self.conn.closed:
            self.conn = psycopg.connect(application_name="kloudkart_freshness", connect_timeout=5)
            self.conn.autocommit = True
        return self.conn

    def landed(self):
        out = {}
        for p in Path(self.a.landing).glob("events_*.csv"):  # dot-files (.partial) are not landed yet
            try:
                out[p.name] = dt.datetime.fromtimestamp(p.stat().st_mtime, UTC)
            except FileNotFoundError:
                pass
        return out

    def measure(self):
        t = now()
        files = self.landed()
        new = set(files) - self.known_files
        if new:
            self.last_new_file = t
        self.known_files = set(files)
        cur = self.db().cursor()
        names = list(files)
        # committed by ANY job version: after a Drill 2 cut-over (v1 -> v2) a file
        # committed by v2 is just as queryable
        cur.execute("SELECT source_file FROM file_ingest_log WHERE source_file = ANY(%s)", (names,))
        committed = {r[0] for r in cur.fetchall()}
        pending = {n: m for n, m in files.items() if n not in committed}
        oldest_pending_age = max(((t - m).total_seconds() for m in pending.values()), default=0.0)
        cur.execute(
            "SELECT coalesce(max(latency_s), 0), count(*) FROM file_ingest_log WHERE committed_at > %s",
            (self.last_check,),
        )
        worst_committed, n_committed = cur.fetchone()
        cur.execute("SELECT max(committed_at) FROM batch_ledger")
        last_batch = cur.fetchone()[0]
        self.last_check = t
        fresh = max(oldest_pending_age, float(worst_committed))
        return {
            "freshness_s": round(fresh, 1),
            "pending_files": len(pending),
            "oldest_pending_age_s": round(oldest_pending_age, 1),
            "worst_committed_since_last_s": round(float(worst_committed), 1),
            "committed_since_last": n_committed,
            "last_batch_committed_at": last_batch,
            "seconds_since_new_file": round((t - self.last_new_file).total_seconds(), 1),
        }

    # -------------------------------------------------------------- output
    def send(self, subject, body):
        msg = EmailMessage()
        msg["From"] = self.a.mail_from
        msg["To"] = self.a.mail_to
        msg["Subject"] = subject
        msg.set_content(body)
        try:
            with smtplib.SMTP(self.a.smtp_host, self.a.smtp_port, timeout=10) as s:
                s.send_message(msg)
            log("email_sent", subject=subject)
        except (OSError, smtplib.SMTPException) as e:
            log("email_failed", subject=subject, error=f"{type(e).__name__}: {e}")

    def body(self, m, headline):
        return (
            f"{headline}\n\n"
            f"Shopper numbers are {m.get('freshness_s', '?')} s behind (target: under {self.a.threshold:g} s).\n"
            f"Files waiting to be loaded: {m.get('pending_files', '?')}"
            f" (oldest waiting {m.get('oldest_pending_age_s', '?')} s)\n"
            f"Last batch committed at: {m.get('last_batch_committed_at', '?')}\n"
            f"Detail: {m.get('error', '')}\n\n"
            f"Who acts: the on-call data engineer.\n"
            f"First step: runbook.md, section 'Freshness alert fired' -> check the job is running "
            f"(scripts/status.sh), then the last batch in the ledger and the job log.\n"
            f"Monitor host: {socket.gethostname()}  time (UTC): {now():%Y-%m-%d %H:%M:%S}\n"
        )

    # -------------------------------------------------------------- loop
    def step(self):
        try:
            m = self.measure()
            breach = m["freshness_s"] > self.a.threshold
        except Exception as e:  # DB down = can't prove freshness
            self.conn = None
            m = {"error": f"{type(e).__name__}: {str(e).splitlines()[0][:200]}", "freshness_s": None}
            breach = True
        t = now()

        # quiet feed: separate from staleness
        quiet_for = (t - self.last_new_file).total_seconds()
        if not self.quiet and quiet_for > self.a.quiet_after and m.get("pending_files", 0) == 0:
            self.quiet = True
            self.send(
                "[Kloud Kart] FEED QUIET: no new shopper files",
                f"No new shopper-event file has landed for {quiet_for / 60:.0f} minutes.\n"
                f"This is NOT a staleness alert: everything that arrived has been loaded.\n"
                f"If the shop is open, ask the web team whether the storefront export is running.\n",
            )
        elif self.quiet and quiet_for < self.a.interval * 2:
            self.quiet = False
            self.send("[Kloud Kart] FEED RESUMED", "New shopper-event files are landing again.\n")

        if breach:
            self.breaches += 1
            self.healthy = 0
            self.peak = max(self.peak, m["freshness_s"] or 0)
        else:
            self.healthy += 1
            self.breaches = 0

        if self.state == "OK" and self.breaches >= self.a.fire_after:
            self.state, self.fired_at, self.last_sent = "FIRING", t, t
            self.send(
                f"[Kloud Kart] FIRING: shopper numbers stale ({m.get('freshness_s')} s > {self.a.threshold:g} s)",
                self.body(m, f"FIRING after {self.breaches} consecutive checks over {self.a.threshold:g} s."),
            )
        elif (
            self.state == "FIRING" and breach and (t - self.last_sent).total_seconds() >= self.a.remind_every
        ):
            self.last_sent = t
            self.send(
                f"[Kloud Kart] STILL FIRING ({(t - self.fired_at).total_seconds() / 60:.0f} min): "
                f"shopper numbers {m.get('freshness_s')} s behind",
                self.body(m, f"Still firing since {self.fired_at:%H:%M:%S} UTC."),
            )
        elif self.state == "FIRING" and self.healthy >= self.a.clear_after:
            dur = (t - self.fired_at).total_seconds()
            self.send(
                "[Kloud Kart] RESOLVED: shopper numbers fresh again",
                self.body(
                    m,
                    f"RESOLVED. Stale for {dur / 60:.1f} min (fired {self.fired_at:%H:%M:%S} UTC), "
                    f"worst lag {self.peak:.0f} s.",
                ),
            )
            self.state, self.fired_at, self.peak = "OK", None, 0.0

        log(
            "check",
            state=self.state,
            breach=breach,
            consecutive_breaches=self.breaches,
            consecutive_healthy=self.healthy,
            quiet=self.quiet,
            **m,
        )

    def run(self):
        log("monitor_started", **{k: v for k, v in vars(self.a).items()})
        while True:
            started = time.time()
            self.step()
            time.sleep(max(0.0, self.a.interval - (time.time() - started)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", default=os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
    ap.add_argument("--interval", type=float, default=15)
    ap.add_argument("--threshold", type=float, default=30)
    ap.add_argument("--fire-after", type=int, default=2)
    ap.add_argument("--clear-after", type=int, default=2)
    ap.add_argument("--remind-every", type=float, default=900)
    ap.add_argument("--quiet-after", type=float, default=600)
    ap.add_argument("--smtp-host", default=os.environ.get("SMTP_HOST", "mailpit"))
    ap.add_argument("--smtp-port", type=int, default=int(os.environ.get("SMTP_PORT", "1025")))
    ap.add_argument("--mail-from", default="freshness-monitor@kloudkart.example")
    ap.add_argument("--mail-to", default="data-oncall@kloudkart.example")
    Monitor(ap.parse_args()).run()


if __name__ == "__main__":
    main()
