#!/usr/bin/env python3
"""Summarise a file_latency.csv: p50/p95/max landed-to-queryable, files > 30 s."""
import csv, statistics, sys
rows = list(csv.DictReader(open(sys.argv[1])))
lat = sorted(float(r["latency_s"]) for r in rows)
if not lat:
    sys.exit("no rows")
def pct(p):
    k = (len(lat) - 1) * p / 100
    f = int(k); c = min(f + 1, len(lat) - 1)
    return lat[f] + (lat[c] - lat[f]) * (k - f)
first = rows[0]["landed_at"]; last = rows[-1]["landed_at"]
print(f"files={len(lat)} rows={sum(int(r['data_rows']) for r in rows)} landed {first} .. {last}")
print(f"landed->queryable s: p50={pct(50):.2f} p95={pct(95):.2f} p99={pct(99):.2f} max={lat[-1]:.2f} min={lat[0]:.2f}")
print(f"files over 30 s: {sum(1 for x in lat if x > 30)} ({100*sum(1 for x in lat if x > 30)/len(lat):.2f}%)")
