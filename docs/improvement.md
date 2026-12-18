# Improvement beyond the brief: a "carts filling, nobody buying" alert during promotions

## The problem it solves

Nana's own example is last month's phone-accessories flash sale. Shoppers kept adding to cart without checking out, a clear sign that the discount wasn't enough, and **nobody saw it in time to act**.

The brief's scoreboard makes that pattern *visible*, but only to someone who is staring at it, comparing two columns and remembering what normal looked like an hour ago. During a two-hour sale that is a lot to ask. The freshness alert won't help either: it fires when numbers stop arriving, not when they say something bad.

What was missing is someone, or something, watching the *meaning* of the numbers and telling the person who can change the offer.

## What I built

**`jobs/alerts/conversion_alert.py`** is a small separate program (150 lines). It reads only the live per-minute scoreboard, so it adds nothing to the ingestion path. Each check (every 60 s by default), for each category, it compares two cart-to-purchase rates:
- **recent:** purchases ÷ cart adds over the last 10 minutes
- **normal:** the same rate over the 60 minutes before that

**When it alerts:**
- A check is a **breach** when there are at least 30 recent cart adds (so a quiet category can't cause noise) **and** the recent rate is more than 50% below normal.
- **Fires after 3 breaches in a row**, emails a reminder at most every 30 minutes, and **sends "resolved" after 3 healthy checks**. This is the same shape as the freshness alert, so on-call sees one pattern.

**Promotion calendar:** `sql/003_promotions.sql` holds a table where marketing adds a row per promotion (name, category, start, end). When a promotion is running for the category, the email names it.

**The email is written for the person who can act.** It says what happened in numbers, who acts (the promotions lead for that category) and the first thing to check (is the offer showing at checkout: price, coupon, stock, delivery fee; then whether to deepen the discount).

**Demo, reproducible with `scripts/demo_conversion_alert.sh`.** Evidence: [evidence/improvement_demo/](../evidence/improvement_demo/).
- **The simulation (clearly labelled):** `tools/simulate_stalled_promo.py` runs the real generator and passes its files into the landing folder unchanged, except between minutes 12 and 19, when it **holds back Phones and Accessories purchases**. That's "carts fill, nobody buys". Everything else is untouched; 90 purchase rows were held back in total.
- **Settings:** the watch ran with demo-scale windows (last 5 minutes vs the 10 before, checks every 30 s) so the demo fits in 26 minutes. All other thresholds were the defaults.

| Time (UTC, 2026-12-18) | What happened |
|---|---|
| 08:19:16 | Promotion "Phone accessories flash sale" recorded for Phones and Accessories |
| 08:19:29 | Feed starts; the watch checks every 30 s. The rate holds at 20–24%. **No alerts for any category.** |
| 08:31:35 | First purchase withheld (minute 12) |
| **08:34:30** | **Email: "PROMO WATCH: Phones and Accessories carts are not converting during promotion 'Phone accessories flash sale'"**. Last 5 min: 254 cart adds → 16 purchases (6%); the 10 min before: 590 → 132 (22%). That's **2 min 55 s after the problem started.** |
| 08:38:29 | Purchases flow again (minute 19) |
| **08:41:00** | **Email: "RESOLVED: Phones and Accessories converting again"**. "Lasted 7 min, worst rate 0%." |
| 08:48:19 | Reconciliation against the feed: **PASS 13/13**. The watch only reads, so the data is untouched. |

Across 224 category checks, the 13 breaches were all Phones and Accessories, all inside the bad window, and produced **one** alert and **one** all-clear. The other three categories never breached.

## What it is worth to Nana

- **The difference between acting during the sale and reading about it the next morning.** In the demo the promotions lead would have known within **3 minutes**. With the default windows (10 vs 60 minutes, checked every minute) expect about 8–10 minutes. That still leaves most of a two-hour flash sale to fix the offer.
- **Scale of what is at stake.** In the demo, phone accessories normally converted about 22% of cart adds. A sale that stalls for an hour at that cart rate (about 50 cart adds a minute in the demo feed) loses **roughly 650 purchases**. At the demo's average phone-accessory purchase of GHS 2,187 (261 purchases, GHS 570,764), that's **about GHS 1.4 million**. This is an order-of-magnitude illustration from simulated data, not a forecast.
- **It answers the exact question Nana keeps raising**, and it uses the scoreboard she is already paying for, so there is nothing new to learn.
- **The marketing budget depends on the trial.** The fashion sale five weeks out decides it. A system that *tells the team* when a promotion is failing is a stronger case than a dashboard that only shows it.

## What it cost

- **Build:**
  - 150 lines for the watch
  - a 10-line table for the promotion calendar
  - 69 lines for the simulation used to test it
  - 49 lines for the demo script
  - about two hours including the demo
- **Running cost:** one query per check against the scoreboard. Measured: **median 0.4 ms**, worst 2.5 ms, over 356 scoreboard rows (20 runs, default windows; [query_cost.txt](../evidence/improvement_demo/query_cost.txt)). It runs as its own small process. If it stops, the scoreboard and the freshness alert are unaffected.
- **Operating cost:**
  - Marketing has to add a row per promotion. Without one the alert still works; it just doesn't name the promotion.
  - Someone has to own the email.
- **Risks and limits:**
  - **Thresholds are set from simulated data.** "50% below normal with at least 30 cart adds" produced no false alarms in this run. Real traffic may need tuning after the first real promotion.
  - **It compares against the last hour**, so a promotion that is weak *from its first minute* looks normal. Comparing against the same hour on a previous day would catch that. Not built.
  - **It cannot tell why** conversion fell (a weak discount, a broken checkout, an out-of-stock item). The email says what to check first, but a person decides.
