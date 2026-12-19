# Memo to Nana

**From:** Pipeline engineer, Kloud Kart live shopper activity trial

**Date:** 18 December 2026

**Subject:** Live shopper numbers: results, and what to do before the fashion sale

## What I found

Counted naively, the feed would mislead you: a re-upload like last month's adds **51% phantom purchases**, prices sent in pesewas inflate revenue by **170%**, and other spellings of "purchase" hide **almost half** of purchases. All are now caught; bad rows are kept aside for checking, never silently dropped.

**Re-uploads: yes, you are safe. A re-upload cannot double-count, in the stored events or in the scoreboard.** Each event has its own reference number and only the first copy is kept; the scoreboard is recounted from those events. Re-sending 200 files added zero.

## What I built

| You asked for | Status |
|---|---|
| Numbers under 30 seconds old | **Met.** 95% within 11 s (sale: 8 s); slowest 23 s. |
| A day's purchases exact, nothing twice | **Met** against a full recount, every test. Final at 07:00 two days later. |
| Survives late, re-sent or half-written files, and crashes | **Met.** After every forced crash, counts were still exact. |
| Per-category scoreboard, by minute | **Met.** Your analyst can read it any time. |
| Hear about stale numbers | **Met.** On-call emailed 45 s after a stop, then "all clear". |
| Is the system the right size? | **Smaller is enough.** See recommendation 1. |
| Extra: warn when carts fill but nobody buys | **Built.** Emailed 3 minutes after buying stalled in a test sale; no false alarms. |

## What I recommend

1. **Run the simpler, lighter version.** I built and measured both. Your busiest expected moment (a flash sale after a year of tripled growth) is about 65 events a second; the simple version stays under 30 seconds up to **1,000 a second**, with the same numbers and the same protection.
2. **Keep incoming files on the server's own disk**, not a folder shared from a desktop PC (4× slower).
3. **Agree the "final at 07:00 two days later" rule with Finance** before they compare totals.
4. **Use the "carts filling, nobody buying" warning for every promotion**, from the fashion sale on.

## What I could not stand behind

- **Finance's own books.** The numbers match the feed exactly; I have not seen Finance's records.
- **The real feed.** All tests used a simulator; the real feed may have other problems.
- **Long busy periods.** High-volume tests lasted 3 minutes, and both 20-minute tests slowed for a reason I could not pin down. Before the sale, test for as long as the sale.
- **The surprise drills.** I rehearsed both recovery drills; the unannounced ones are to come.
