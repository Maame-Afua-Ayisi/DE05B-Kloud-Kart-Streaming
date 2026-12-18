#!/usr/bin/env python3
"""
python_ingester.py - the "simpler design" for ADR-004: no Spark.

A plain Python loop that polls the landing folder every --poll seconds, takes
files it hasn't committed yet (oldest first), parses them with the same
parsing.py rules, and writes them through the same batch_writer.write_batch():
same tables, same COPY + ON CONFLICT, same scoreboard recompute, same ledger.
It exists so the Spark job is compared against a fair, equally correct
alternative, not a straw man.

What it does NOT have (on purpose, it's the developer's proposal):
  * no checkpoint: "what's done" is the file_ingest_log table, read at start
  * no parallelism: one process, one core
  * a --settle delay instead of Spark's short-read check: files younger than
    --settle seconds are left for the next poll (non-atomic writes, F-04)

    docker compose exec spark python3 /opt/kloudkart/jobs/ingest/python_ingester.py --poll 5
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "core"))   # jobs/core
import parsing as P  # noqa: E402
import scoreboard as SB  # noqa: E402
from batch_writer import DB, log, write_batch  # noqa: E402

UTC = dt.timezone.utc


def parse_file(path: Path, landed_at):
    lines = path.read_bytes().decode("utf-8").splitlines()
    f = {"source_file": path.name, "landed_at": landed_at, "physical": 0, "header": 0,
         "data": 0, "valid": 0, "quarantined": 0}
    valid, quarantined = [], []
    for i, line in enumerate(lines, 1):
        if line == "":
            continue
        f["physical"] += 1
        if P.is_header(line):
            f["header"] += 1
            continue
        f["data"] += 1
        r = P.parse_line(line)
        base = {"source_file": path.name, "source_line": i, "landed_at": landed_at, "line": line}
        if r.ok:
            f["valid"] += 1
            valid.append({**r.event, **base})
        else:
            f["quarantined"] += 1
            fields = P.split_line(line)
            quarantined.append({**base, "reason": r.reason, "event_id": fields[0] if fields else None})
    return f, valid, quarantined


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--poll", type=float, default=5.0, help="seconds between folder polls")
    ap.add_argument("--settle", type=float, default=1.0, help="skip files modified less than this many s ago")
    ap.add_argument("--max-files", type=int, default=50)
    ap.add_argument("--landing", default=os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
    ap.add_argument("--version", default="v1")
    ap.add_argument("--scoreboards", default="v1")
    cfg = ap.parse_args()
    cfg.query_name = f"simple_{cfg.version}"
    cfg.scoreboard_specs = [SB.get(n) for n in cfg.scoreboards.split(",")]

    conn = DB.get()
    done = {r[0] for r in conn.execute("SELECT source_file FROM file_ingest_log WHERE query_name=%s",
                                       (cfg.query_name,))}
    batch_id = conn.execute("SELECT coalesce(max(batch_id)+1, 0) FROM batch_ledger WHERE query_name=%s",
                            (cfg.query_name,)).fetchone()[0]
    conn.commit()
    log("simple_ingester_started", query=cfg.query_name, poll_s=cfg.poll, settle_s=cfg.settle,
        already_done=len(done), next_batch=batch_id)

    while True:
        t0 = time.time()
        cands = []
        for p in Path(cfg.landing).glob("events_*.csv"):
            if p.name in done:
                continue
            m = p.stat().st_mtime
            if t0 - m >= cfg.settle:
                cands.append((m, p.name, p))
        cands.sort()
        while cands:
            chunk, cands = cands[:cfg.max_files], cands[cfg.max_files:]
            started = dt.datetime.now(UTC)
            files, valid, quarantined = [], [], []
            for m, _, p in chunk:
                f, v, q = parse_file(p, dt.datetime.fromtimestamp(m, UTC))
                files.append(f); valid += v; quarantined += q
            res = write_batch(DB.get(), cfg, batch_id, files, valid, quarantined, started)
            done.update(f["source_file"] for f in files)
            lat = [(dt.datetime.now(UTC) - f["landed_at"]).total_seconds() for f in files]
            log("batch_committed", batch_id=batch_id, files=len(files),
                data_rows=len(valid) + len(quarantined), quarantined=len(quarantined), **(res or {}),
                max_landed_to_commit_s=round(max(lat), 2),
                took_s=round((dt.datetime.now(UTC) - started).total_seconds(), 2))
            batch_id += 1
        time.sleep(max(0.0, cfg.poll - (time.time() - t0)))


if __name__ == "__main__":
    main()
