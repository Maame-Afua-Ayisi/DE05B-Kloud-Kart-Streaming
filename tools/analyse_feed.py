#!/usr/bin/env python3
"""
analyse_feed.py - exploration of landed feed files, for data_findings.md.

Plain Python, no Spark, no database. Reads every events_*.csv in the given
folders (in landing order: mtime, then name), quantifies each defect
independently, and reconciles every physical line into exactly one bucket:

  physical lines = header lines + blank lines + data rows
  data rows      = valid unique + exact dup (same file) + replayed (identical,
                   other file) + re-sent id (same id, other payload)
                   + quarantined (by reason)

Precedence matches the pipeline: a row is first validated (quarantine wins),
then valid rows are deduplicated on event_id, first arrival wins.

    python tools/analyse_feed.py landing_explore/normal [more folders] \
        --truth landing_explore/truth_normal.json --out evidence/x.md
"""

from __future__ import annotations

import argparse
import collections as C
import datetime as dt
import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs" / "core"))
import parsing as P  # noqa: E402

RE_NAME = re.compile(r"^events_(\d{6})_(\d{8}T\d{6})\.csv$")


def pct(n, d):
    return f"{(100.0 * n / d):.2f}%" if d else "n/a"


def ts_format(s: str) -> str:
    s = s.strip()
    for name, rx in (
        ("YYYY-MM-DD HH:MM:SS", P.RE_TS_PLAIN),
        ("ISO +00:00", P.RE_TS_ISO),
        ("epoch ms", P.RE_TS_EPOCH_MS),
        ("DD/MM/YYYY HH:MM", P.RE_TS_DAYFIRST),
    ):
        if rx.match(s):
            return name if P.parse_ts(s) else f"{name} (invalid value)"
    return f"unparseable: {s!r}"


def price_kind(price: str, cur: str) -> str:
    p, c = price.strip(), cur.strip()
    if c == "GHS" and P.RE_PRICE.match(p):
        return "GHS n.nn"
    if c == "GHp" and P.RE_PESEWAS.match(p):
        return "GHp integer pesewas"
    return f"unparseable: {p!r} (currency {c!r})"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("folders", nargs="+", type=Path)
    ap.add_argument("--truth", type=Path, action="append", default=[])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--json", type=Path)
    a = ap.parse_args()

    files = []
    for d in a.folders:
        for p in d.glob("events_*.csv"):
            files.append(p)
    files.sort(key=lambda p: (p.stat().st_mtime, p.name))

    tot = C.Counter()
    per_file = []
    defects = C.Counter()  # independent defect counts over data rows
    dist = {
        k: C.Counter()
        for k in (
            "event_type_raw",
            "ts_format",
            "price_kind",
            "category_raw",
            "qty_by_type",
            "city_raw",
            "fields",
            "device",
        )
    }
    first_seen = {}  # event_id -> (file, line_no, payload12, valid)
    buckets = C.Counter()
    q_reasons = C.Counter()
    resent_orig_quarantined = 0
    lateness_s = []  # landed(mtime) - event_time, valid rows
    cross_day = 0
    dayfirst_ambiguous = 0
    product_prices = C.defaultdict(C.Counter)
    bad_price_rows = []  # (pid, raw price)
    ghp_rows = []  # (pid, ghs value)
    sessions = C.defaultdict(list)  # session -> [(event_time, type_norm, raw type)]
    name_vs_mtime = []
    seqs = []
    unique_valid = []  # parsed events kept

    for p in files:
        m = RE_NAME.match(p.name)
        seq, stamp = int(m.group(1)), dt.datetime.strptime(m.group(2), "%Y%m%dT%H%M%S")
        seqs.append(seq)
        mtime = dt.datetime.fromtimestamp(p.stat().st_mtime, dt.timezone.utc).replace(tzinfo=None)
        name_vs_mtime.append((mtime - stamp).total_seconds())
        raw = p.read_bytes().decode("utf-8")
        lines = raw.splitlines()
        fc = C.Counter(physical=len(lines))
        has_header = bool(lines) and P.is_header(lines[0])
        header_cols = len(P.split_line(lines[0])) if has_header else None
        width = C.Counter()
        for ln_no, line in enumerate(lines, 1):
            if P.is_header(line):
                fc["header"] += 1
                continue
            if not line.strip():
                fc["blank"] += 1
                continue
            fc["data"] += 1
            f = P.split_line(line)
            width[len(f)] += 1
            dist["fields"][len(f)] += 1
            # ---- independent defect detection (only where the field exists)
            if len(f) < 12:
                defects["truncated row (<12 fields)"] += 1
            if len(f) == 13:
                defects["13th column ab_variant"] += 1
            if len(f) > 1:
                dist["ts_format"][ts_format(f[1])] += 1
                if P.parse_ts(f[1]) is None:
                    defects["invalid timestamp"] += 1
                if P.RE_TS_DAYFIRST.match(f[1].strip()) and int(f[1][:2]) <= 12:
                    dayfirst_ambiguous += 1
            if len(f) > 2 and not f[2].strip():
                defects["blank session_id"] += 1
            if len(f) > 3 and not f[3].strip():
                defects["blank customer_id (guest)"] += 1
            if len(f) > 4:
                pid = f[4].strip()
                if not pid:
                    defects["blank product_id"] += 1
                elif not (P.CATALOGUE_MIN <= int(pid) <= P.CATALOGUE_MAX):
                    defects["product_id outside catalogue"] += 1
            if len(f) > 5:
                dist["category_raw"][f[5]] += 1
                if f[5] not in P.CANONICAL_CATEGORIES.values():
                    defects["category not canonical (case/space/&)"] += 1
                    if P.norm_category(f[5]) is None:
                        defects["category unrecoverable"] += 1
            if len(f) > 6:
                dist["event_type_raw"][f[6]] += 1
                if f[6] not in ("view", "add_to_cart", "purchase"):
                    defects["event_type non-canonical spelling"] += 1
            if len(f) > 7:
                q = f[7].strip()
                t6 = P.norm_event_type(f[6]) if len(f) > 6 else None
                dist["qty_by_type"][(t6, q)] += 1
                if not P.RE_INT.match(q) or int(q) <= 0:
                    defects["quantity <= 0"] += 1
            if len(f) > 9:
                k = price_kind(f[8], f[9])
                dist["price_kind"][k] += 1
                if k.startswith("GHp"):
                    defects["price in pesewas (GHp)"] += 1
                elif k.startswith("unparseable"):
                    defects["price unparseable"] += 1
            if len(f) > 10:
                dist["device"][f[10]] += 1
            if len(f) > 11:
                dist["city_raw"][f[11]] += 1
                if "," in f[11]:
                    defects["city with region suffix"] += 1
                if f[11].strip() == "Lagos":
                    defects["city Lagos (cross-border)"] += 1

            # ---- pipeline classification
            r = P.parse_fields(f)
            eid = f[0].strip() if f else ""
            payload = tuple(x.strip() for x in f[1:12])
            if not r.ok:
                buckets[f"quarantined: {r.reason}"] += 1
                q_reasons[r.reason] += 1
                fc["quarantined"] += 1
                first_seen.setdefault(eid, (p.name, ln_no, payload, False))
                continue
            if eid in first_seen:
                ofile, oline, opayload, ovalid = first_seen[eid]
                if not ovalid:
                    # original was quarantined; pipeline would INSERT this one
                    resent_orig_quarantined += 1
                    first_seen[eid] = (p.name, ln_no, payload, True)
                    buckets["valid unique (original quarantined)"] += 1
                    fc["valid"] += 1
                    unique_valid.append(r.event)
                    continue
                if opayload == payload and ofile == p.name:
                    buckets["duplicate: exact copy, same file"] += 1
                elif opayload == payload:
                    buckets["duplicate: identical row, other file (replay)"] += 1
                else:
                    buckets["duplicate: re-sent old event_id, other payload"] += 1
                fc["dup"] += 1
                continue
            first_seen[eid] = (p.name, ln_no, payload, True)
            buckets["valid unique"] += 1
            fc["valid"] += 1
            ev = r.event
            unique_valid.append(ev)
            late = (mtime - ev["event_time"]).total_seconds()
            lateness_s.append(late)
            if ev["event_time"].date() != mtime.date():
                cross_day += 1
            if ev["product_known"] and ev["currency_raw"] == "GHS" and ev["unit_price_ghs"] is not None:
                product_prices[ev["product_id"]][ev["unit_price_ghs"]] += 1
            if ev["currency_raw"] == "GHp" and ev["unit_price_ghs"] is not None:
                ghp_rows.append((ev["product_id"], ev["unit_price_ghs"]))
            if ev["session_id"]:
                sessions[ev["session_id"]].append(
                    (ev["event_time"], ev["event_type"], f[6].strip(), ev["product_id"])
                )

        # quarantined bad-price rows' raw values, for repair analysis
        per_file.append(
            {
                "file": p.name,
                "seq": seq,
                "mtime": mtime.isoformat(),
                "header": has_header,
                "header_cols": header_cols,
                "widths": dict(width),
                **fc,
            }
        )
        tot.update(fc)

    # price repair analysis: compare unparseable literal values with true price
    for p in files:
        for line in p.read_bytes().decode().splitlines():
            if P.is_header(line):
                continue
            f = P.split_line(line)
            if len(f) >= 12 and price_kind(f[8], f[9]).startswith("unparseable"):
                pid = f[4].strip()
                bad_price_rows.append((int(pid) if pid.isdigit() else None, f[8], P.norm_event_type(f[6])))

    modal = {pid: c.most_common(1)[0][0] for pid, c in product_prices.items()}
    ghp_match = sum(1 for pid, v in ghp_rows if pid in modal and abs(modal[pid] - v) < 0.005)
    ghp_checkable = sum(1 for pid, v in ghp_rows if pid in modal)
    literal_rows = [(pid, raw) for pid, raw, _ in bad_price_rows if raw.strip() in ("GHS 240.00", "1,240.00")]
    lit_match = 0
    lit_detail = []
    for pid, raw in literal_rows:
        val = float(raw.replace("GHS", "").replace(",", "").strip())
        true = modal.get(pid)
        lit_match += int(true is not None and abs(true - val) < 0.005)
        lit_detail.append((pid, raw, true))
    price_consistency = sum(1 for c in product_prices.values() if len(c) == 1)

    # checkout analysis: what precedes checkout in the same session
    # for each purchase-like spelling: does the same session hold an
    # add_to_cart of the same product? (file order is shuffled within a batch
    # and event times jitter by 25 s, so "the previous event" is unreliable)
    prev_of = C.Counter()
    for evs in sessions.values():
        carts = {pid for _, t, _, pid in evs if t == "add_to_cart"}
        for _, t, rawt, pid in evs:
            if t == "purchase":
                prev_of[(rawt, "cart of same product in session" if pid in carts else "no cart seen")] += 1

    # truth cross-check (generator manifest; never used by the pipeline)
    truth_rows = None
    if a.truth:
        truth_rows = {}
        for t in a.truth:
            for f in json.loads(t.read_text())["files"]:
                truth_rows[f["file"]] = f
    truth_mismatch = []
    if truth_rows is not None:
        for pf in per_file:
            t = truth_rows.get(pf["file"])
            if t is None:
                continue  # replay files are not in the manifest
            if t["rows"] != pf.get("data", 0) or t["header"] != pf["header"]:
                truth_mismatch.append((pf["file"], t["rows"], pf.get("data", 0)))

    data = tot["data"]
    late_sorted = sorted(lateness_s)

    def late_count(lo, hi=None):
        return sum(1 for x in lateness_s if x >= lo and (hi is None or x < hi))

    seq_sorted = sorted(seqs)
    gaps = [(x, y) for x, y in zip(seq_sorted, seq_sorted[1:], strict=False) if y != x + 1]

    out = []
    w = out.append
    w(f"# Feed analysis: {', '.join(str(d) for d in a.folders)}\n")
    w(
        f"Generated {dt.datetime.now(dt.timezone.utc):%Y-%m-%dT%H:%M:%SZ} by "
        f"`python tools/analyse_feed.py {' '.join(sys.argv[1:])}`\n"
    )
    w("## File structure\n")
    hdrless = [x for x in per_file if not x["header"]]
    extra = [x for x in per_file if (x["header_cols"] == 13) or 13 in x["widths"]]
    w(
        f"| item | count |\n|---|---|\n| files | {len(per_file)} |\n"
        f"| files with no header row | {len(hdrless)} ({pct(len(hdrless), len(per_file))}) |\n"
        f"| files with 13th column `ab_variant` | {len(extra)} ({pct(len(extra), len(per_file))}) |\n"
        f"| sequence range | {seq_sorted[0]}..{seq_sorted[-1]} |\n"
        f"| sequence gaps | {gaps[:10]} |\n"
        f"| file mtime minus file-name stamp (s): min / median / max | "
        f"{min(name_vs_mtime):.1f} / {statistics.median(name_vs_mtime):.1f} / {max(name_vs_mtime):.1f} |\n"
    )
    w(f"\nHeaderless files: {[x['file'] for x in hdrless]}\n")
    w(f"\n13-column files: {[x['file'] for x in extra]}\n")
    w("\n## Reconciliation, every physical line\n")
    w("| line class | rows | % of data rows |\n|---|---:|---:|")
    w(f"| **physical lines** | {tot['physical']} | |")
    w(f"| header lines | {tot['header']} | |")
    w(f"| blank lines | {tot['blank']} | |")
    w(f"| **data rows** | {data} | 100.00% |")
    for k in sorted(buckets, key=lambda k: (-buckets[k], k)):
        w(f"| {k} | {buckets[k]} | {pct(buckets[k], data)} |")
    s = sum(buckets.values())
    w(f"| **sum of buckets** | {s} | {'OK = data rows' if s == data else 'MISMATCH'} |")
    w(
        f"\nCheck: physical {tot['physical']} = header {tot['header']} + blank "
        f"{tot['blank']} + data {data} -> "
        f"{'OK' if tot['physical'] == tot['header'] + tot['blank'] + data else 'MISMATCH'}\n"
    )
    w(
        f"Re-sent ids whose first occurrence was quarantined (pipeline inserts the "
        f"re-send as a new event): **{resent_orig_quarantined}**\n"
    )
    if truth_rows is not None:
        w(
            f"Generator manifest cross-check: {len(truth_mismatch)} file(s) disagree "
            f"on data-row count/header {truth_mismatch[:5]}\n"
        )

    w("\n## Independent defect counts (a row can have several)\n")
    w("| defect | rows | % of data rows |\n|---|---:|---:|")
    for k, v in sorted(defects.items(), key=lambda kv: -kv[1]):
        w(f"| {k} | {v} | {pct(v, data)} |")

    for k in ("event_type_raw", "ts_format", "price_kind", "category_raw", "city_raw", "fields", "device"):
        w(f"\n### {k}\n\n| value | rows |\n|---|---:|")
        for val, n in dist[k].most_common():
            w(f"| `{val}` | {n} |")
    w("\n### quantity by normalised event type\n\n| type | quantity | rows |\n|---|---|---:|")
    for (t, q), n in sorted(dist["qty_by_type"].items(), key=lambda kv: (str(kv[0][0]), kv[0][1])):
        w(f"| {t} | {q} | {n} |")

    w("\n## Prices\n")
    w(
        f"- Products with a single GHS price across all valid rows: {price_consistency}/{len(product_prices)}"
        " (each product has one fixed price, so the price can be checked)"
    )
    w(f"- GHp rows whose value/100 equals the product's GHS price: {ghp_match}/{ghp_checkable}")
    w(
        f"- 'GHS 240.00' / '1,240.00' literal rows whose stripped value equals the product's real price: "
        f"{lit_match}/{len(literal_rows)}"
    )
    w(f"- literal-price rows (product_id, raw, true price): {lit_detail[:12]}")
    bp = C.Counter((raw, t) for _, raw, t in bad_price_rows)
    w(f"- unparseable price rows by (raw value, event type): {dict(bp)}")

    w("\n## Event types\n")
    w("| spelling | same-session add_to_cart of same product | rows |\n|---|---|---:|")
    for (rawt, k), n in sorted(prev_of.items()):
        w(f"| `{rawt}` | {k} | {n} |")

    w("\n## Late data (valid unique rows; lateness = file mtime minus event_time)\n")
    if lateness_s:
        n = len(lateness_s)
        w("| bucket | rows | % |\n|---|---:|---:|")
        for lab, lo, hi in (
            ("< 0 s (event after landing; clock skew)", -1e12, 0),
            ("0-30 s", 0, 30),
            ("30 s - 2 min", 30, 120),
            ("2-25 min", 120, 1500),
            ("25 min - 2 h", 1500, 7200),
            ("2-31 h", 7200, 31 * 3600),
            (">= 31 h", 31 * 3600, None),
        ):
            c = late_count(lo, hi)
            w(f"| {lab} | {c} | {pct(c, n)} |")
        w(
            f"\nmax lateness {late_sorted[-1] / 3600:.2f} h; p50 {statistics.median(late_sorted):.1f} s; "
            f"event date != landing date (crosses midnight UTC): {cross_day} rows ({pct(cross_day, n)})\n"
        )
        w(
            f"DD/MM rows with day <= 12 (a month-first parse gives a valid but wrong date): {dayfirst_ambiguous}. "
            "On days 13-31 a month-first parse fails outright (month > 12); on days 1-12 of every month it "
            "silently swaps day and month.\n"
        )

    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text("\n".join(out) + "\n", encoding="utf-8")
    if a.json:
        a.json.write_text(
            json.dumps(
                {
                    "totals": tot,
                    "buckets": buckets,
                    "defects": defects,
                    "q_reasons": q_reasons,
                    "per_file": per_file,
                },
                default=str,
                indent=1,
            )
        )
    print("\n".join(out[:60]))


if __name__ == "__main__":
    main()
