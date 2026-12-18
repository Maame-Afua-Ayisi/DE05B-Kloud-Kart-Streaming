#!/usr/bin/env python3
"""Summarise a file_latency.csv: p50/p95/max landed-to-queryable, files > 30 s."""

import csv
import sys

from percentile import pct

with open(sys.argv[1], newline="") as fh:
    rows = list(csv.DictReader(fh))
lat = sorted(float(r["latency_s"]) for r in rows)
if not lat:
    sys.exit("no rows")
first = rows[0]["landed_at"]
last = rows[-1]["landed_at"]
over = sum(1 for x in lat if x > 30)
print(f"files={len(lat)} rows={sum(int(r['data_rows']) for r in rows)} landed {first} .. {last}")
print(
    f"landed->queryable s: p50={pct(lat, 50):.2f} p95={pct(lat, 95):.2f} "
    f"p99={pct(lat, 99):.2f} max={lat[-1]:.2f} min={lat[0]:.2f}"
)
print(f"files over 30 s: {over} ({100 * over / len(lat):.2f}%)")
