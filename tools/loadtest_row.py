#!/usr/bin/env python3
"""Build one CSV row for a load-test step directory."""
import csv, re, statistics, sys
d, engine, asked, step_min, pending, drain, rec, settings = sys.argv[1:9]
gen = open(f"{d}/generator.log").read()
m = re.search(r"achieved ([\d,]+) events/s", gen)
achieved = m.group(1).replace(",", "") if m else ""
rows = list(csv.DictReader(open(f"{d}/file_latency.csv")))
lat = sorted(float(r["latency_s"]) for r in rows) or [float("nan")]
def pct(p):
    k = (len(lat) - 1) * p / 100; f = int(k); c = min(f + 1, len(lat) - 1)
    return lat[f] + (lat[c] - lat[f]) * (k - f)
cpu, mem, dbcpu = [], [], []
def mib(s):
    v = s.split("/")[0].strip(); n = float(re.sub(r"[^\d.]", "", v))
    return n * (1024 if "GiB" in v else 1 if "MiB" in v else 1 / 1024)
for r in csv.DictReader(open(f"{d}/stats.csv")):
    c = float(r["cpu_pct"].rstrip("%") or 0)
    if "spark" in r["container"]:
        cpu.append(c); mem.append(mib(r["mem_usage"]))
    else:
        dbcpu.append(c)
nrows = sum(int(r["data_rows"]) for r in rows)
print(",".join(str(x) for x in [engine, asked, achieved, step_min, len(rows), nrows,
      f"{pct(50):.2f}", f"{pct(95):.2f}", f"{lat[-1]:.2f}", sum(1 for x in lat if x > 30), pending, drain,
      f"{statistics.mean(cpu):.0f}" if cpu else "", f"{max(cpu):.0f}" if cpu else "",
      f"{max(mem):.0f}MiB" if mem else "", f"{max(dbcpu):.0f}" if dbcpu else "", rec, settings]))
