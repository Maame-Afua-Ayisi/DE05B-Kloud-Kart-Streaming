#!/usr/bin/env python3
"""revenue_impact.py - what each defect does to purchase count / revenue if
NOT handled. Plain Python over landed files, using parsing.py as the correct
baseline.  python tools/revenue_impact.py <folder>..."""

import collections as C
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs" / "core"))
import parsing as P

files = sorted(
    [p for d in sys.argv[1:] for p in Path(d).glob("events_*.csv")], key=lambda p: (p.stat().st_mtime, p.name)
)
seen, base_n, base_rev = {}, 0, 0.0
imp = C.defaultdict(lambda: [0, 0.0])  # defect -> [purchase rows, GHS delta]
neg = []
modal = C.defaultdict(C.Counter)
rows = []
for p in files:
    mtime = dt.datetime.fromtimestamp(p.stat().st_mtime, dt.timezone.utc).replace(tzinfo=None)
    for ln, line in enumerate(p.read_text().splitlines(), 1):
        if P.is_header(line):
            continue
        f = P.split_line(line)
        rows.append((p.name, ln, f, P.parse_fields(f), mtime))
        r = rows[-1][3]
        if (
            r.ok
            and r.event["currency_raw"] == "GHS"
            and r.event["unit_price_ghs"]
            and r.event["product_known"]
        ):
            modal[r.event["product_id"]][r.event["unit_price_ghs"]] += 1
true_price = {k: c.most_common(1)[0][0] for k, c in modal.items()}

for name, ln, f, r, mtime in rows:
    eid = f[0].strip() if f else ""
    if r.ok:
        ev = r.event
        val = (ev["quantity"] or 0) * (ev["unit_price_ghs"] or 0)
        if (mtime - ev["event_time"]).total_seconds() < 0:
            neg.append((name, ln, f[1], mtime.isoformat()))
        if eid in seen:
            if ev["event_type"] == "purchase":
                same = seen[eid][1] == tuple(f[1:12])
                k = (
                    "duplicates: replayed file (identical row, new file name)"
                    if same and seen[eid][0] != name
                    else "duplicates: exact copy in same file"
                    if same
                    else "duplicates: re-sent old event_id"
                )
                imp[k][0] += 1
                imp[k][1] += val
            continue
        seen[eid] = (name, tuple(f[1:12]))
        if ev["event_type"] != "purchase":
            continue
        base_n += 1
        base_rev += val
        raw_t = f[6].strip()
        if raw_t != "purchase":
            imp[f"event type spelled {raw_t!r} (missed by exact match)"][0] += 1
            imp[f"event type spelled {raw_t!r} (missed by exact match)"][1] -= val
        if ev["currency_raw"] == "GHp":
            imp["pesewa price read as cedis (x100)"][0] += 1
            imp["pesewa price read as cedis (x100)"][1] += val * 99
        if f[5] not in P.CANONICAL_CATEGORIES.values():
            imp["category spelling (split into a 5th+ category)"][0] += 1
        if ev["event_time"].date() != mtime.date():
            imp["late event: event day != landing day"][0] += 1
            imp["late event: event day != landing day"][1] += val
        if P.RE_TS_DAYFIRST.match(f[1].strip()):
            imp["DD/MM timestamp (month-first parse swaps/fails)"][0] += 1
    else:
        if len(f) > 6 and P.norm_event_type(f[6]) == "purchase":
            k = f"quarantined purchase: {r.reason}"
            imp[k][0] += 1
            if r.reason == P.Q_BAD_PRICE and len(f) > 9:
                raw = f[8].strip()
                if raw in ("GHS 240.00", "1,240.00") and f[4].strip().isdigit():
                    tp = true_price.get(int(f[4]))
                    imp["  of which literal 240/1,240 'repaired' -> wrong revenue"][0] += 1
                    q = int(f[7]) if P.RE_INT.match(f[7].strip()) else 1
                    imp["  of which literal 240/1,240 'repaired' -> wrong revenue"][1] += q * (
                        float(raw.replace("GHS", "").replace(",", "")) - (tp or 0)
                    )
            if r.reason == P.Q_BAD_QTY:
                q = int(f[7]) if P.RE_INT.match(f[7].strip()) else 0
                pr = P.parse_price(f[8], f[9]) or 0
                imp[k][1] += q * pr
print(f"baseline (correct): {base_n} purchases, GHS {base_rev:,.2f}")
print("| defect if unhandled | purchase rows | GHS effect on revenue | % of revenue |\n|---|---:|---:|---:|")
for k, (n, v) in sorted(imp.items(), key=lambda kv: -abs(kv[1][1])):
    print(f"| {k} | {n} | {v:+,.2f} | {100 * v / base_rev:+.2f}% |")
print(f"\nnegative lateness rows: {neg}")
