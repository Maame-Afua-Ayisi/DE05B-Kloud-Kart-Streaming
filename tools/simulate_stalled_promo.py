#!/usr/bin/env python3
"""
simulate_stalled_promo.py - SIMULATION for the conversion-watch demo (docs/improvement.md).

Runs the real generator into a staging folder and forwards each finished file
into landing (atomic rename). Between --bad-from and --bad-to minutes into the
run, it drops purchase/checkout rows for one category: "shoppers keep adding
phone accessories to cart, but the discount isn't enough, so they don't buy".
Everything else passes through untouched. This is a test scenario, not the
production feed; files it changes are listed in its output.

    python tools/simulate_stalled_promo.py --minutes 25 --bad-from 12 --bad-to 20 \
        --category "Phones and Accessories"
"""

import argparse
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs" / "core"))
import parsing as P  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--minutes", type=float, default=25)
ap.add_argument("--bad-from", type=float, default=12)
ap.add_argument("--bad-to", type=float, default=20)
ap.add_argument("--category", default="Phones and Accessories")
ap.add_argument("--cohort", default="cohort_1")
ap.add_argument("--staging", type=Path, default=Path("landing_staging"))
ap.add_argument("--landing", type=Path, default=Path("landing"))
a = ap.parse_args()
a.staging.mkdir(exist_ok=True)
for p in a.staging.glob("*"):
    p.unlink()

gen = subprocess.Popen(
    [
        sys.executable,
        "event_generator.py",
        "--cohort",
        a.cohort,
        "--out",
        str(a.staging),
        "--minutes",
        str(a.minutes),
    ],
    stdout=subprocess.DEVNULL,
)
t0 = time.time()
print(f"scenario start; weak-discount window for {a.category!r}: minutes {a.bad_from}-{a.bad_to}", flush=True)
dropped_total = 0
while True:
    done = gen.poll() is not None
    for f in sorted(a.staging.glob("events_*.csv")):
        if time.time() - f.stat().st_mtime < 0.5 and not done:
            continue  # the generator may still be copying it (F-04)
        el = (time.time() - t0) / 60
        lines = f.read_text(encoding="utf-8").splitlines(keepends=True)
        out, dropped = [], 0
        bad = a.bad_from <= el < a.bad_to
        for line in lines:
            if bad and not P.is_header(line):
                r = P.parse_line(line.rstrip("\r\n"))
                if r.ok and r.event["category"] == a.category and r.event["event_type"] == "purchase":
                    dropped += 1
                    continue
            out.append(line)
        tmp = a.landing / f".{f.name}.partial"
        tmp.write_text("".join(out), encoding="utf-8", newline="")
        tmp.rename(a.landing / f.name)
        f.unlink()
        dropped_total += dropped
        if dropped:
            print(
                f"{time.strftime('%H:%M:%S', time.gmtime())}Z minute {el:5.1f} {f.name}: "
                f"dropped {dropped} {a.category} purchase rows (simulated)",
                flush=True,
            )
    if done:
        break
    time.sleep(0.2)
print(f"scenario end; {dropped_total} purchase rows withheld in total", flush=True)
