#!/usr/bin/env python3
"""
inspect_schema.py - column-by-column schema inspection of landed feed files.

Looks at the RAW text only: no cleaning rules, no type conversion, no database,
and deliberately not jobs/core/parsing.py, so it is an independent look at what
the feed actually contains. For every file it records whether there is a header
and how many fields each row has; for each column position it reports:

  present / blank counts, distinct values, the value shapes found (digits -> 9,
  letters -> a/A, runs counted: "2026-12-17" -> "9{4}-9{2}-9{2}"), named formats
  for the columns that have a documented one, min/max where numeric, and every
  distinct value when there are few (categories, event types, devices ...).

    python tools/inspect_schema.py landing_explore/normal_only landing_explore/flash \
        --out evidence/schema_inspection.md
"""

from __future__ import annotations

import argparse
import collections as C
import csv
import re
from pathlib import Path

HEADER = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]
EXTRA = "ab_variant"  # the 13th column some files carry (documented in event_generator.py)

# where each column lands in the database (sql/001_schema.sql, raw_events)
TARGET = {
    "event_id": "event_id text PRIMARY KEY",
    "event_time": "event_time timestamptz NOT NULL (+ event_date)",
    "session_id": "session_id text",
    "customer_id": "customer_id text (NULL = guest)",
    "product_id": "product_id integer + product_known boolean",
    "category": "category text NOT NULL",
    "event_type": "event_type text, one of view/add_to_cart/purchase",
    "quantity": "quantity integer > 0",
    "unit_price": "unit_price_ghs numeric(12,2) + price_raw text",
    "currency": "currency_raw text",
    "device": "device text",
    "city": "city text",
    EXTRA: "ab_variant text",
}

# named formats: the shapes a column is documented or expected to have
NAMED = {
    "event_id": [("e- + 13 hex", r"e-[0-9a-f]{13}")],
    "event_time": [
        ("YYYY-MM-DD HH:MM:SS", r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}"),
        ("ISO YYYY-MM-DDTHH:MM:SS+00:00", r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00"),
        ("epoch, 13 digits (ms)", r"\d{13}"),
        ("epoch, 10 digits (s)", r"\d{10}"),
        ("DD/MM/YYYY HH:MM", r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}"),
    ],
    "session_id": [("s- + 10 hex", r"s-[0-9a-f]{10}")],
    "customer_id": [("c- + 6 digits", r"c-\d{6}")],
    "product_id": [("integer", r"-?\d+")],
    "quantity": [("integer", r"-?\d+")],
    "unit_price": [("decimal, 2 places", r"\d+\.\d{2}"), ("integer", r"\d+")],
}
NUMERIC = {"product_id", "quantity", "unit_price"}
FEW = 30  # list every distinct value when a column has at most this many


def shape(v: str) -> str:
    s = re.sub(r"[0-9]", "9", v)
    s = re.sub(r"[a-z]", "a", s)
    s = re.sub(r"[A-Z]", "A", s)
    return re.sub(r"(.)\1+", lambda m: f"{m.group(1)}{{{len(m.group(0))}}}", s)


def num(v: str):
    try:
        return float(v)
    except ValueError:
        return None


def inspect(folders):
    files = sorted(p for f in folders for p in Path(f).glob("events_*.csv"))
    st = C.Counter()
    width = C.Counter()  # fields per data row
    vals = C.defaultdict(C.Counter)  # column -> value -> count
    for p in files:
        with p.open(newline="", encoding="utf-8", errors="replace") as fh:
            rows = list(csv.reader(fh))
        st["files"] += 1
        has_header = bool(rows) and [c.strip().lower() for c in rows[0][:12]] == HEADER
        st["files_with_header" if has_header else "files_without_header"] += 1
        if has_header and len(rows[0]) > 12:
            st["header_with_extra_column"] += 1
        for i, r in enumerate(rows):
            if i == 0 and has_header:
                st["header_lines"] += 1
                continue
            if not r or all(not c.strip() for c in r):
                st["blank_lines"] += 1
                continue
            st["data_rows"] += 1
            width[len(r)] += 1
            for j, v in enumerate(r[:13]):
                vals[(HEADER + [EXTRA])[j]][v] += 1
    return files, st, width, vals


def md_profile(name, c: C.Counter, data_rows: int) -> list[str]:
    present = sum(c.values())
    blank = sum(n for v, n in c.items() if v.strip() == "")
    nonblank = {v: n for v, n in c.items() if v.strip() != ""}
    out = [
        f"#### `{name}` → {TARGET[name]}",
        "",
        f"- present in {present:,} of {data_rows:,} data rows; blank {blank:,} ({100 * blank / max(present, 1):.2f}% of present); "
        f"{len(nonblank):,} distinct non-blank values",
    ]
    ws = sum(n for v, n in nonblank.items() if v != v.strip())
    if ws:
        out.append(f"- {ws:,} values with leading/trailing spaces")
    if name in NAMED:
        rest = dict(nonblank)
        parts = []
        for label, rx in NAMED[name]:
            r = re.compile(rf"^{rx}$")
            hit = {v: n for v, n in rest.items() if r.match(v)}
            if hit:
                parts.append(f"{label}: {sum(hit.values()):,}")
                for v in hit:
                    rest.pop(v)
        out.append("- named formats: " + ("; ".join(parts) if parts else "none matched"))
        if rest:
            shapes = C.Counter()
            for v, n in rest.items():
                shapes[shape(v)] += n
            ex = sorted(rest.items(), key=lambda kv: -kv[1])[:6]
            out.append(
                f"- **outside the named formats: {sum(rest.values()):,} rows**, shapes "
                + ", ".join(f"`{s}` ×{n:,}" for s, n in shapes.most_common(6))
                + "; examples "
                + ", ".join(f"`{v}` ×{n:,}" for v, n in ex)
            )
    if name in NUMERIC:
        nums = [(num(v), n) for v, n in nonblank.items() if num(v) is not None]
        if nums:
            lo, hi = min(x for x, _ in nums), max(x for x, _ in nums)
            out.append(f"- numeric range of the parseable values: {lo:g} to {hi:g}")
            if name == "quantity":
                dist = C.Counter()
                for x, n in nums:
                    dist[int(x) if x == int(x) else x] += n
                out.append("- values: " + ", ".join(f"`{k}` ×{n:,}" for k, n in sorted(dist.items())))
            if name == "product_id":
                inside = sum(n for x, n in nums if 9001 <= x <= 9026)
                out.append(
                    f"- inside the 9001-9026 catalogue: {inside:,}; outside: {sum(n for _, n in nums) - inside:,}"
                )
    elif len(nonblank) <= FEW:
        out.append(
            "- every value: "
            + ", ".join(f"`{v}` ×{n:,}" for v, n in sorted(nonblank.items(), key=lambda kv: -kv[1]))
        )
    elif name not in NAMED:
        shapes = C.Counter()
        for v, n in nonblank.items():
            shapes[shape(v)] += n
        out.append("- shapes: " + ", ".join(f"`{s}` ×{n:,}" for s, n in shapes.most_common(6)))
    out.append("")
    return out


def report(label, folders, files, st, width, vals) -> list[str]:
    o = [
        f"## {label}",
        "",
        f"Folders: {', '.join(f'`{f}`' for f in folders)}",
        "",
        "| Measure | Count |",
        "|---|---:|",
    ]
    for k in (
        "files",
        "files_with_header",
        "files_without_header",
        "header_with_extra_column",
        "header_lines",
        "blank_lines",
        "data_rows",
    ):
        o.append(f"| {k.replace('_', ' ')} | {st[k]:,} |")
    o += ["", "Fields per data row (12 expected):", "", "| Fields | Rows |", "|---:|---:|"]
    o += [f"| {w} | {n:,} |" for w, n in sorted(width.items())]
    o += ["", "### Columns", ""]
    for name in HEADER + [EXTRA]:
        if vals.get(name):
            o += md_profile(name, vals[name], st["data_rows"])
    return o


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("folders", nargs="+")
    ap.add_argument("--out")
    a = ap.parse_args()
    out = [
        "# Schema inspection (raw text, column by column)",
        "",
        "Produced by `python tools/inspect_schema.py " + " ".join(a.folders) + "`. Raw values only: "
        "no cleaning rules, no type conversion, not `jobs/core/parsing.py`. Shapes: digit → 9, "
        "lower-case letter → a, upper-case → A, runs counted.",
        "",
    ]
    for f in a.folders:
        files, st, width, vals = inspect([f])
        out += report(Path(f).name, [f], files, st, width, vals)
    text = "\n".join(out) + "\n"
    if a.out:
        Path(a.out).write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
