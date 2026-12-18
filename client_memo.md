# Memo to Nana

**From:** Pipeline engineer, Kloud Kart live shopper activity trial
**Date:** 18 December 2026
**Subject:** Live shopper numbers: what works, what it proves, and what I recommend before the fashion sale

## What I found

The shopper feed is messier than it looks. Counted naively, last month's kind of re-upload would have reported **51% more purchases than really happened**. Prices sent in pesewas would have inflated revenue by **170%**, and different spellings of "purchase" would have hidden **almost half** of all purchases. Every one of these is now caught, counted and kept aside for checking, not silently dropped.

**You asked for a plain yes or no on re-uploads. Yes: a re-upload cannot double-count, in the stored events or in the scoreboard.** Every shopper event carries its own reference number, and the system keeps only the first copy of each. The scoreboard is recounted from those stored events, never added to. When I re-sent 200 files, the number of new events was zero.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Numbers under 30 seconds old | **Met.** Normal day: 95% of files ready within 11 s, slowest 23 s. Flash sale: 95% within 8 s. None over 30 s. | latency report |
| A day's purchases exact, nothing counted twice | **Met against the feed.** Every test run matched a recount of the feed exactly. A day is final at 07:00 two days later, once very late purchases are in. | data findings, decisions 002–003 |
| Survives files out of order, re-sent or half-written | **Met.** Includes the system being shut down mid-save: it restarted and every count was still exact. | post-mortem, runbook |
| Live per-category scoreboard, every minute | **Met.** Readable by your analyst at any time. | decision 002 |
| Hear about stale numbers from the system | **Met.** An email reached on-call 45 seconds after I stopped the system, plus an "all clear" when it recovered. | decision 005 |
| Is the system the right size? | **The simpler design is enough.** See below. | load test, decision 004 |
| Extra: warn when carts fill but nobody buys | **Built and demonstrated.** In a simulated stalled sale, the promotions team got an email 3 minutes after shoppers stopped buying, and an "all clear" when buying resumed. No false alarms. | improvement |

## What I recommend

1. **Run the simpler, lighter version of the system.** I built and measured both. The heavier "big data" engine is not needed: Kloud Kart's busiest expected moment, a flash sale after a year of tripled growth, is about 65 shopper events a second. The simple version stayed under 30 seconds up to **1,000 a second**, 15 times that peak, using a small fraction of the machine. Both give the same numbers and the same protection against double counting.
2. **Keep incoming files on the server's own disk**, not in a folder shared in from a desktop PC. On the shared folder, finding new files was about four times slower.
3. **Agree the "day is final at 07:00 two days later" rule with Finance** before they compare totals.
4. **Turn on the "carts filling, nobody buying" warning for every promotion**, starting with the fashion sale.

## What I could not stand behind

- **Matching Finance's own books.** I proved the numbers match the feed exactly, but I have not seen Finance's records.
- **The real feed.** All tests used the web team's simulator. The real feed may have problems the simulator doesn't.
- **Long busy periods.** High-volume tests lasted 3 minutes each, and the 20-minute normal test slowed down in its second half for a reason I could not pin down. Before the fashion sale, run a test as long as the sale.
- **The surprise drills.** I rehearsed both drills myself. The instructor's unannounced drills are still to come.
