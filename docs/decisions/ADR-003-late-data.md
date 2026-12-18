# ADR-003: Accept events of any lateness, correct their scoreboard window on arrival, and call a day final at D+2 07:00 UTC

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Pipeline engineer (author of this repo)

## Context

Measured on the 20-minute normal run (data_findings F-05), with lateness = file landed time − event time:

| Lateness | Share of events |
|---|---:|
| ≤ 30 s | 95.36% |
| 30 s – 2 min | 1.18% |
| 2–25 min | 3.04% |
| 2–30 h | 0.41% (max exactly 30.00 h) |

0.28% of events land on a different UTC date from the one they happened on.

Two things depend on lateness:
1. The **live scoreboard**, in 1-minute event-time windows. A late event belongs to an old window.
2. **Finance's daily match.** A day's purchases keep arriving for up to 30 hours after the day ends.

**Assumption, made explicit:** Finance's day is the **UTC calendar date of the event**. Kloud Kart is in Ghana; Africa/Accra is UTC+0 with no daylight saving, so local day = UTC day. If Finance instead closes on *order received* time or another cut-off, only the `daily_purchases` view changes; the stored data supports either.

## Decision

1. **No lateness threshold for storage.** Raw events accept any lateness. Because dedup is the global primary key (ADR-002), lateness can never cause double-counting, so there's nothing to protect by dropping late rows.
2. **No Spark watermark and no Spark state.** The streaming query is stateless: it parses and hands each batch to PostgreSQL. The scoreboard window of a late event is **recomputed when the event arrives** (ADR-002), so old windows correct themselves.
3. **The day-final rule:** day D is **provisional** until **D+2 07:00 UTC**, then **final**. That's the end of D (D+1 00:00) + the 30 h maximum lateness observed + 1 h margin for pipeline delay. The `daily_purchases` view shows the status.
4. **After final:** a purchase for day D that arrives after D+2 07:00 is still stored and still corrects D's scoreboard, but it is **listed in `late_corrections`** as a correction to D. It is never moved into another day. Finance gets a list, not a silent change.

## Alternatives considered

### Alternative A: Spark watermark of 30 minutes, dropping later events

- **How it would work:** `withWatermark("event_time", "30 minutes")`, and drop or aggregate only within it.
- **Why it is attractive:** Bounded state; the classic streaming design.
- **Why rejected:**
  - The 0.41% of events that are hours late would never be counted: about 16 orders a day at 4,000 a day.
  - Finance's match would fail every day by exactly those orders.
  - The cost of being wrong is a permanent, silent undercount.

### Alternative B: Spark watermark of 31 hours with a streaming aggregation

- **How it would work:** Keep 31 h of window state in Spark (4 categories × about 1,860 one-minute windows: small).
- **Why it is attractive:** Covers the observed tail.
- **Why rejected:**
  - It adds checkpointed state that a Drill 2 change strands, so a rebuild needs the raw data anyway.
  - It counts rows before the database's global dedup (ADR-002 Alternative C).
  - An event later than 31 h is still dropped for good.
  - The recompute-from-raw design gives the same result without state and without a cliff.

### Alternative C: Close each day at midnight and push late events into "today"

- **How it would work:** The daily total freezes at 00:00 UTC; anything late is counted on the day it arrives.
- **Why it is attractive:** Simple, and the number never changes after midnight.
- **Why rejected:** Both days are then wrong against Finance, which books an order on the day it happened. That's the exact mismatch Nana is trying to eliminate.

### Alternative D: Final at D+1 07:00 (24 h tail assumption)

- **How it would work:** Shorter wait for a final number.
- **Why it is attractive:** Finance sees a final figure a day earlier.
- **Why rejected:** The measured tail is 30 h. Lateness of 2–30 h is uniform in whole hours in the simulator, and event times are spread across the day, so **about 40%** of hours-late events (P = 0.397, computed over L = 2..30 h and a uniform time of day) would arrive after this "final" point. That's about 6 orders a day.

## Consequences

- **What this buys:**
  - **No event is ever dropped for being late.**
  - **The scoreboard is correct for every window** once its events have landed, proved window by window by `reconcile.py`.
  - **No Spark state means Drill 2 changes never strand state.**
  - **Finance gets a definite moment when a day stops moving,** plus an explicit list of any correction after it.
- **What this costs:**
  - **A day's purchase total isn't final until about 31 h after the day ends.** Nana sees provisional numbers in the meantime.
  - **A late event rewrites an old scoreboard window,** so a chart of "minute 10:05" can change after the fact.
- **What it costs the client if I am wrong:**
  - If production lateness exceeds 31 h, a "final" day changes. `late_corrections` shows each such purchase with its event day, so Finance reconciles by exception rather than discovering a mismatch.
  - If Finance's day isn't the UTC event date, the provisional/final rule has to be re-based on their cut-off. One view changes; the data doesn't.
- **What would make me revisit this:**
  - Production lateness data, which the simulator caps at 30 h.
  - Finance's actual day boundary.
  - Nana needing a final number sooner, which would trade certainty for speed.

## What this survives

- **An hours-late event that crosses midnight:** stored with its event date, its window recomputed, the day still provisional. Covered by reconcile's daily totals.
- **A late re-send of an old id:** dropped by the PK, whatever its lateness.
- **A whole-afternoon replay arriving the next day:** no new rows, no window changes.
- **An event after the day is final:** stored, the window corrected, and listed in `late_corrections`.
- **A change to the scoreboard grouping or window (Drill 2):** no Spark state to migrate; backfill from raw.
- **Tripling, with a flash sale on top (64.9 events/s): yes, measured.** There is no watermark and no state held in memory, so more volume doesn't grow anything that has to be kept; a late event just recomputes its own window. The load-test feed carries the same late events, and every step reconciled 13/13, window by window ([loadtest_results.md](../loadtest_results.md)).
- **A swap to a queue: yes. Reasoned, not built.** The rule is about the event's own time and the day it belongs to (final at D+2 07:00 UTC), not about files, so it doesn't change. A late event simply arrives as a later message. One thing to check on the day: the queue must keep messages longer than the job could be down, or a long outage loses events that a folder would have kept.
