#!/usr/bin/env python3
"""
watch_partial_writes.py - catch non-atomic writes in the landing folder.

Polls a folder as fast as it can and records every size it sees for each
visible events_*.csv. A file observed at more than one size was visible to a
reader before it was complete (the generator's ~2% shutil.copyfile path).
Dot-prefixed .partial files are listed separately: Spark's file source ignores
names starting with '.' or '_'.

    python tools/watch_partial_writes.py <folder> --seconds 120 --out evidence/partial_watch.txt
"""
import argparse
import collections
import os
import time
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("folder", type=Path)
ap.add_argument("--seconds", type=float, default=120)
ap.add_argument("--out", type=Path)
a = ap.parse_args()

sizes = collections.defaultdict(list)   # name -> distinct sizes, in order seen
partial_seen = set()
polls = 0
end = time.time() + a.seconds
while time.time() < end:
    polls += 1
    try:
        with os.scandir(a.folder) as it:
            for e in it:
                if e.name.startswith("."):
                    partial_seen.add(e.name)
                    continue
                if not e.name.startswith("events_"):
                    continue
                try:
                    s = e.stat().st_size
                except FileNotFoundError:
                    continue
                lst = sizes[e.name]
                if not lst or lst[-1] != s:
                    lst.append(s)
    except FileNotFoundError:
        pass

grew = {n: s for n, s in sizes.items() if len(s) > 1}
lines = [f"polls={polls} over {a.seconds:.0f}s ({polls / a.seconds:.0f}/s)",
         f"visible events_*.csv files observed: {len(sizes)}",
         f"dot-prefixed temp files observed: {len(partial_seen)}",
         f"files seen at >1 size (readable before complete): {len(grew)}"]
lines += [f"  {n}: sizes seen {s}" for n, s in sorted(grew.items())]
zero = [n for n, s in sizes.items() if s[0] == 0]
lines.append(f"files first seen at 0 bytes: {len(zero)}")
text = "\n".join(lines)
print(text)
if a.out:
    a.out.write_text(text + "\n")
