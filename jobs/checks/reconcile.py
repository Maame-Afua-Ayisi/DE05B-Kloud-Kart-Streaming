#!/usr/bin/env python3
"""
reconcile.py - independent proof that PostgreSQL matches the feed.

Plain Python, no Spark. Re-reads every landed file (landing folder plus any
archive folder) with the shared rules in parsing.py, works out what the
database SHOULD hold, and diffs it against what it DOES hold:

  files        every committed file's row accounting matches the file on disk
  raw_events   exactly the expected distinct valid events, field for field
  quarantine   exactly the expected (file, line, reason) set
  scoreboard   every (category, window[, dims]) row equals a recount from the feed
  internal     scoreboard totals == raw_events totals; ledger inserted == rows
  pending      landed files not yet committed (FAIL only if older than --grace)

Prints PASS/FAIL per check; exit code 0 only if every check passes.
--repair inserts whatever is missing (e.g. a file read while half-written)
through the same idempotent statements the job uses, then re-checks.

Run inside the spark container (psycopg + PG* env are there):
    docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py
"""

from __future__ import annotations

import argparse
import re
import collections as C
import datetime as dt
import os
import sys
import time
from decimal import Decimal
from pathlib import Path

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "core")
)  # jobs/core
import parsing as P  # noqa: E402
import scoreboard as SB  # noqa: E402

UTC = dt.timezone.utc
EPOCH_BIN = dt.datetime(2000, 1, 1)


def window_start(t: dt.datetime, minutes: int) -> dt.datetime:
    secs = int((t - EPOCH_BIN).total_seconds())
    return EPOCH_BIN + dt.timedelta(seconds=secs - secs % (minutes * 60))


def money(x) -> Decimal:
    return Decimal(str(x)).quantize(Decimal("0.01")) if x is not None else None


args_archive = [None]


def read_feed(folders, committed: set[str] | None):
    """Expected state from the files on disk, landing order (mtime, name)."""

    def listing():
        found = {}
        for d in folders:
            if d and Path(d).is_dir():
                # archives (Spark keeps each file's full source path below it) are searched recursively;
                # landing only at its top level, so landing/_archive is read as an archive, not as landing
                for p in (
                    Path(d).rglob("events_*.csv") if d in args_archive[0] else Path(d).glob("events_*.csv")
                ):
                    found.setdefault(p.name, p)  # a file being archived can briefly exist in both places
        return found

    def stat_read(name, p, found):
        """Spark may archive a file between our listing and our read: look again, once."""
        for attempt in (0, 1):
            try:
                return p.stat().st_mtime, p.read_bytes()
            except FileNotFoundError:
                if attempt:
                    raise
                p = found[name] = listing()[name]

    found = listing()
    data = {name: stat_read(name, p, found) for name, p in list(found.items())}

    # Landing order = the generator's file sequence number (events_<seq>_<ts>.csv).
    # Not mtime: Spark's archive step re-stamps a file's mtime when it moves it,
    # so an archived file would sort after files that landed later than it did.
    def order(n):
        m = re.match(r"events_(\d+)_", n)
        return (int(m.group(1)) if m else float("inf"), data[n][0], n)

    files = sorted(data, key=order)
    per_file, valid, quarantine, seen = {}, {}, {}, set()
    for name in files:
        p = found[name]
        mtime = dt.datetime.fromtimestamp(data[name][0], UTC)
        lines = data[name][1].decode("utf-8").splitlines()
        st = C.Counter(physical=len([ln for ln in lines if ln != ""]))
        include = committed is None or p.name in committed
        for i, line in enumerate(lines, 1):
            if line == "":
                continue
            if P.is_header(line):
                st["header"] += 1
                continue
            st["data"] += 1
            r = P.parse_line(line)
            if not r.ok:
                st["quarantined"] += 1
                if include:
                    quarantine[(p.name, i)] = (r.reason, line)
                continue
            st["valid"] += 1
            eid = r.event["event_id"]
            if eid in seen:
                st["duplicates"] += 1
                continue
            if include:
                seen.add(eid)
                st["inserted"] += 1
                valid[eid] = dict(r.event, source_file=p.name, source_line=i, landed_at=mtime)
            # a file not yet committed doesn't claim its ids: the job hasn't seen it
        per_file[p.name] = {"mtime": mtime, "path": p, **st}
    return per_file, valid, quarantine


def expected_scoreboard(valid: dict, spec) -> dict:
    minutes = int(spec["window"].split()[0]) * (60 if "hour" in spec["window"] else 1)
    sb = C.defaultdict(lambda: [0, 0, 0, 0, Decimal("0.00")])
    for e in valid.values():
        key = [e["category"], window_start(e["event_time"], minutes).replace(tzinfo=UTC)]
        for d in spec["dims"]:
            key.append(e.get(d) or "(none)")
        row = sb[tuple(key)]
        if e["event_type"] == "view":
            row[0] += 1
        elif e["event_type"] == "add_to_cart":
            row[1] += 1
        else:
            row[2] += 1
            row[3] += e["quantity"]
            row[4] += e["quantity"] * money(e["unit_price_ghs"])
    return {k: tuple(v[:4]) + (money(v[4]),) for k, v in sb.items()}


class Report:
    def __init__(self):
        self.results = []

    def check(self, name, ok, detail=""):
        self.results.append((name, ok))
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  -- {detail}" if detail else ""), flush=True)

    @property
    def ok(self):
        return all(ok for _, ok in self.results)


def human_seconds(s: float) -> str:
    """60 -> '60 s', 900 -> '15 min', 100000 -> '27.8 h': readable in a check line."""
    if s < 120:
        return f"{s:g} s"
    if s < 7200:
        return f"{s / 60:g} min" if s % 60 == 0 else f"{s / 60:.1f} min"
    return f"{s / 3600:.1f} h"


def run_checks(conn, args, specs) -> tuple[Report, dict]:
    rep = Report()
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")  # one consistent snapshot
        cur = conn.cursor()
        # a file committed by more than one query version (Drill 2 overlap) keeps its first record
        cur.execute(
            "SELECT DISTINCT ON (source_file) source_file, data_rows, inserted, duplicates, quarantined, "
            "physical_lines, header_lines, batch_id, query_name FROM file_ingest_log WHERE query_name = ANY(%s) "
            "ORDER BY source_file, committed_at",
            (args.queries,),
        )
        logged = {r[0]: r[1:] for r in cur.fetchall()}
        cur.execute(
            "SELECT event_id, event_time, event_type, category, quantity, unit_price_ghs FROM raw_events"
        )
        db_raw = {r[0]: r[1:] for r in cur.fetchall()}
        cur.execute("SELECT source_file, source_line, reason FROM quarantine")
        db_q = {(r[0], r[1]): r[2] for r in cur.fetchall()}
        db_sb = {}
        for spec in specs:
            dims = "".join(f", {d}" for d in spec["dims"])
            cur.execute(
                f"SELECT category, window_start{dims}, views, add_to_carts, purchases, units, revenue_ghs "
                f"FROM {spec['table']}"
            )
            n = 2 + len(spec["dims"])
            db_sb[spec["table"]] = {tuple(r[:n]): tuple(r[n:]) for r in cur.fetchall()}
        cur.execute(
            "SELECT coalesce(sum(inserted),0), count(*) FROM batch_ledger WHERE query_name = ANY(%s)",
            (args.queries,),
        )
        ledger_inserted, ledger_batches = cur.fetchone()
        cur.execute(
            "SELECT count(*) FILTER (WHERE batch_id >= 0), count(*) FILTER (WHERE batch_id < 0) "
            "FROM raw_events WHERE query_name = ANY(%s)",
            (args.queries,),
        )
        raw_by_job, raw_by_repair = cur.fetchone()
        cur.execute("SELECT to_regclass('repair_log') IS NOT NULL")
        repairs = (0, 0)
        if cur.fetchone()[0]:
            cur.execute(
                "SELECT count(*), coalesce(sum(events_inserted),0) FROM repair_log WHERE query_name = ANY(%s)",
                (args.queries,),
            )
            repairs = cur.fetchone()
        cur.execute("SELECT now()")
        db_now = cur.fetchone()[0]

    committed = set(logged)
    per_file, valid, quarantine = read_feed([args.landing, *sorted(args_archive[0])], committed)
    print(
        f"# {dt.datetime.now(UTC):%Y-%m-%dT%H:%M:%SZ} query={args.query} files on disk={len(per_file)} "
        f"committed={len(committed)} expected valid events={len(valid)} expected quarantined={len(quarantine)}",
        flush=True,
    )

    # files ---------------------------------------------------------------
    pending = [n for n in per_file if n not in committed]
    stale = [n for n in pending if (db_now - per_file[n]["mtime"]).total_seconds() > args.grace]
    rep.check(
        "pending files (landed, not committed) younger than grace",
        not stale,
        f"{len(pending)} pending, {len(stale)} older than {human_seconds(args.grace)}: {stale[:5]}",
    )
    missing_on_disk = [n for n in committed if n not in per_file]
    rep.check(
        "every committed file is still on disk (landing/archive)",
        not missing_on_disk,
        f"{len(missing_on_disk)} missing: {missing_on_disk[:5]}",
    )
    short = [n for n in committed if n in per_file and logged[n][0] != per_file[n]["data"]]
    rep.check(
        "per-file data rows: database == file on disk (no partial reads)",
        not short,
        f"{len(short)} files differ: "
        + ", ".join(f"{n} db={logged[n][0]} disk={per_file[n]['data']}" for n in short[:5]),
    )

    # raw events -----------------------------------------------------------
    exp_ids, db_ids = set(valid), set(db_raw)
    missing, extra = exp_ids - db_ids, db_ids - exp_ids
    rep.check(
        "raw_events: no expected event missing", not missing, f"{len(missing)} missing {sorted(missing)[:5]}"
    )
    rep.check(
        "raw_events: no unexpected event (nothing counted twice or invented)",
        not extra,
        f"{len(extra)} extra {sorted(extra)[:5]}",
    )
    diff = []
    for eid in exp_ids & db_ids:
        e, d = valid[eid], db_raw[eid]
        want = (
            e["event_time"].replace(tzinfo=UTC),
            e["event_type"],
            e["category"],
            e["quantity"],
            money(e["unit_price_ghs"]),
        )
        got = (d[0], d[1], d[2], d[3], money(d[4]))
        if want != got:
            diff.append((eid, want, got))
    rep.check(
        "raw_events: every field matches the feed (time, type, category, qty, price)",
        not diff,
        f"{len(diff)} differ {diff[:2]}",
    )
    rep.check(
        f"raw_events count == expected distinct valid events ({len(exp_ids)})",
        len(db_ids) == len(exp_ids),
        f"db={len(db_ids)}",
    )

    # quarantine -------------------------------------------------------------
    qm = set(quarantine) - set(db_q)
    qx = set(db_q) - set(quarantine)
    qr = [k for k in set(quarantine) & set(db_q) if quarantine[k][0] != db_q[k]]
    rep.check(
        "quarantine: every malformed line kept, with the same reason",
        not (qm or qr),
        f"{len(qm)} missing, {len(qr)} wrong reason",
    )
    rep.check("quarantine: no unexpected rows", not qx, f"{len(qx)} extra")
    by_reason = C.Counter(r for r, _ in quarantine.values())
    print(f"      quarantine by reason: {dict(by_reason)}")

    # scoreboard ---------------------------------------------------------------
    sb_bad = {}
    for spec in specs:
        exp = expected_scoreboard(valid, spec)
        got = db_sb[spec["table"]]
        bad = [
            k
            for k in set(exp) | set(got)
            if exp.get(k) != (tuple(got[k][:4]) + (money(got[k][4]),) if k in got else None)
        ]
        tot_e = [sum(v[i] for v in exp.values()) for i in range(5)]
        tot_g = [sum(v[i] for v in got.values()) for i in range(5)]
        sb_bad[spec["table"]] = bad
        rep.check(
            f"{spec['table']}: every window equals a recount from the feed ({len(exp)} windows)",
            not bad,
            f"{len(bad)} windows differ, e.g. {[(k, exp.get(k), got.get(k)) for k in bad[:2]]}",
        )
        rep.check(
            f"{spec['table']}: totals views/carts/purchases/units/revenue match",
            tot_e == tot_g,
            f"expected {tot_e} got {tot_g}",
        )
        # internal: scoreboard vs raw_events in the database itself
        raw_tot = [sum(1 for d in db_raw.values() if d[1] == t) for t in ("view", "add_to_cart", "purchase")]
        rep.check(
            f"{spec['table']}: totals == raw_events totals in the database",
            tot_g[:3] == raw_tot,
            f"scoreboard {tot_g[:3]} raw {raw_tot}",
        )

    # old vs new scoreboard (Drill 2): rolled up to (category, UTC day) they must agree
    if len(specs) > 1:

        def rollup(table):
            out = C.defaultdict(lambda: [0, 0, 0, 0, Decimal("0.00")])
            for k, v in db_sb[table].items():
                key = (k[0], k[1].date())
                for i in range(5):
                    out[key][i] += v[i]
            return {k: tuple(v) for k, v in out.items()}

        base = rollup(specs[0]["table"])
        for spec in specs[1:]:
            other = rollup(spec["table"])
            rep.check(
                f"rolled up to category x day: {specs[0]['table']} == {spec['table']}",
                base == other,
                f"{sum(1 for k in set(base) | set(other) if base.get(k) != other.get(k))} (category, day) rows differ",
            )

    # ledger --------------------------------------------------------------------
    rep.check(
        "batch_ledger: rows the job wrote == sum(inserted) in its ledger (no out-of-band change)",
        ledger_inserted == raw_by_job,
        f"ledger {ledger_inserted} over {ledger_batches} batches, raw rows written by the job {raw_by_job}, "
        f"by reconcile --repair {raw_by_repair}",
    )
    # the audit trail: a repair that restored job rows leaves the ledger check passing, so say it happened
    print(f"      repairs on record: {repairs[0]} ({repairs[1]} events re-inserted); see table repair_log")

    # daily purchases, the Finance figure
    days = C.defaultdict(lambda: [0, Decimal("0.00")])
    for e in valid.values():
        if e["event_type"] == "purchase":
            days[e["event_time"].date()][0] += 1
            days[e["event_time"].date()][1] += e["quantity"] * money(e["unit_price_ghs"])
    print(
        "      expected daily purchases (UTC day): "
        + ", ".join(f"{d}: {n} / GHS {v}" for d, (n, v) in sorted(days.items()))
    )
    ctx = {
        "valid": valid,
        "quarantine": quarantine,
        "per_file": per_file,
        "short": short,
        "logged": logged,
        "missing": missing,
        "qmissing": qm,
        "pending": pending,
        "sb_bad": sb_bad,
    }
    return rep, ctx


def repair(conn, args, specs, ctx):
    """Insert what's missing, idempotently, and log it. Touches only rows the
    feed proves should exist; never deletes.

    A missing event whose file the job read in full was written by the job and
    removed later, so it goes back under that file's own query and batch: the
    table is restored to what the job wrote and its ledger agrees again. An event
    the job never read (its file was committed short, e.g. read half-written)
    is marked batch_id -1, so the ledger check still shows the job skipped it.
    Every repair is recorded in repair_log either way."""
    valid, quarantine = ctx["valid"], ctx["quarantine"]
    ids = ctx["missing"]
    qkeys = ctx["qmissing"]
    if not ids and not qkeys and not ctx["short"] and not any(ctx["sb_bad"].values()):
        print("repair: nothing to do")
        return
    cols = [
        "event_id",
        "event_time",
        "session_id",
        "customer_id",
        "product_id",
        "product_known",
        "category",
        "event_type",
        "quantity",
        "unit_price_ghs",
        "price_raw",
        "currency_raw",
        "device",
        "city",
        "ab_variant",
        "source_file",
        "source_line",
        "landed_at",
    ]
    with conn.transaction():
        cur = conn.cursor()
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (args.query,))
        cur.execute(
            "CREATE TEMP TABLE ins (source_file text, category text, event_time timestamptz, "
            "city text, device text) ON COMMIT DROP"
        )
        n_ins = 0
        short = set(ctx["short"])
        for eid in sorted(ids):
            e = valid[eid]
            row = [e[c] if c != "event_time" else e[c].replace(tzinfo=UTC) for c in cols]
            rec = ctx["logged"].get(e["source_file"])
            if rec is not None and e["source_file"] not in short:
                owner, batch = rec[-1], rec[-2]  # the job wrote it: restore as it was
            else:
                owner, batch = args.query, -1  # the job never wrote it
            cur.execute(
                f"""WITH i AS (INSERT INTO raw_events ({", ".join(cols)}, query_name, batch_id)
                            VALUES ({", ".join(["%s"] * len(cols))}, %s, %s)
                            ON CONFLICT (event_id) DO NOTHING
                            RETURNING source_file, category, event_time, city, device)
                            INSERT INTO ins SELECT * FROM i""",
                row + [owner, batch],
            )
            n_ins += cur.rowcount
        for f, ln in sorted(qkeys):
            reason, line = quarantine[(f, ln)]
            cur.execute(
                """INSERT INTO quarantine (source_file, source_line, reason, raw_line, landed_at,
                           query_name, batch_id) VALUES (%s,%s,%s,%s,%s,%s,-1)
                           ON CONFLICT (source_file, source_line) DO NOTHING""",
                (f, ln, reason, line, ctx["per_file"][f]["mtime"], args.query),
            )
        for spec in specs:
            SB.refresh(cur, spec, "ins")
            if ctx["sb_bad"].get(spec["table"]):
                # a window that disagrees with the feed is rebuilt from raw_events
                # (idempotent upsert of every window; the scoreboard is a pure
                # function of raw_events, so this can only converge)
                cur.execute(SB.backfill_sql(spec))
        for n in ctx["short"]:
            pf = ctx["per_file"][n]
            cur.execute(
                """UPDATE file_ingest_log SET data_rows=%s, quarantined=%s, physical_lines=%s,
                           header_lines=%s WHERE query_name=%s AND source_file=%s""",
                (pf["data"], pf["quarantined"], pf["physical"], pf["header"], args.query, n),
            )
        cur.execute("""CREATE TABLE IF NOT EXISTS repair_log (repaired_at timestamptz DEFAULT clock_timestamp(),
                       query_name text, events_inserted int, quarantine_inserted int, files_corrected text[])""")
        cur.execute(
            "INSERT INTO repair_log (query_name, events_inserted, quarantine_inserted, files_corrected) "
            "VALUES (%s,%s,%s,%s)",
            (args.query, n_ins, len(qkeys), list(ctx["short"])),
        )
    print(
        f"repair: inserted {n_ins} events, {len(qkeys)} quarantine rows, corrected {len(ctx['short'])} file logs"
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--query", default="stream_v1", help="ledger/ingest-log query name")
    ap.add_argument("--scoreboards", default="v1", help="comma list of scoreboard specs to check")
    ap.add_argument("--landing", default=os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
    ap.add_argument(
        "--archive", default=os.environ.get("ARCHIVE_DIR", "/opt/kloudkart/checkpoints/landing_archive")
    )
    ap.add_argument("--grace", type=float, default=60, help="seconds a landed file may wait uncommitted")
    ap.add_argument("--repair", action="store_true")
    ap.add_argument(
        "--wait-idle", type=float, default=0, help="first wait until no file is pending (up to N seconds)"
    )
    args = ap.parse_args()
    specs = [SB.get(s) for s in args.scoreboards.split(",")]
    args.queries = args.query.split(",")
    # Spark archives to --archive; the plain ingester to landing/_archive (a rename on the same mount)
    args_archive[0] = {args.archive, os.path.join(args.landing, "_archive")}

    import psycopg

    conn = psycopg.connect(application_name="kloudkart_reconcile")
    conn.execute("SET TIME ZONE 'UTC'")
    conn.commit()

    if args.wait_idle:
        end = time.time() + args.wait_idle
        while time.time() < end:
            names = [p.name for p in Path(args.landing).glob("events_*.csv")]  # landing only: archived = done
            c = conn.execute(
                "SELECT count(DISTINCT source_file) FROM file_ingest_log "
                "WHERE query_name = ANY(%s) AND source_file = ANY(%s)",
                (args.queries, names),
            ).fetchone()[0]
            conn.commit()
            if c >= len(names):
                break
            time.sleep(2)

    rep, ctx = run_checks(conn, args, specs)
    if args.repair and not rep.ok:
        args.query = args.queries[-1]  # repairs are attributed to the newest version
        repair(conn, args, specs, ctx)
        print("# re-check after repair")
        rep, ctx = run_checks(conn, args, specs)
    print(
        f"RESULT: {'PASS' if rep.ok else 'FAIL'} ({sum(ok for _, ok in rep.results)}/{len(rep.results)} checks)"
    )
    sys.exit(0 if rep.ok else 1)


if __name__ == "__main__":
    main()
