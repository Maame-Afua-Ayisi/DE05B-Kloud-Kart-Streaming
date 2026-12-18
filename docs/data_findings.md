# Data findings — Kloud Kart

## Summary

I generated the feed for cohort `cohort_1` and analysed every line of it before designing the pipeline:
- a 20-minute normal run (400 files, 31,657 data rows)
- a `--replay` of that run (200 files re-uploaded under new names)
- a 5-minute flash sale (100 files, 18,442 data rows).

The feed has **13 real defects** and **6 things that look wrong but aren't**. Every physical line reconciles to exactly one outcome. The generator's hidden truth manifest, used only to check my counts and never by the pipeline, agrees on every file.

The three defects that would hurt Nana most if uncaught, measured on the normal + replay run against the correct total of **867 purchases, GHS 1,895,954.49**:
1. **Duplicates** (replayed files, re-sent ids, exact copies): **+445 purchases (+51%), +GHS 928,491 (+49%)**. This grows with every re-upload, and double-counting is Nana's top fear.
2. **Prices in pesewas read as cedis**: 11 purchases inflate revenue by **GHS 3.23 M (+170%)**.
3. **Event-type spellings**: an exact match on `purchase` misses **413 of 867 purchases (−46.5% revenue)**.

The replay added 16,018 rows and **zero** new events under my rules.

**How it was produced**

| Run | Command | When (UTC, 2026-12-17) |
|---|---|---|
| Normal | `python event_generator.py --cohort cohort_1 --out landing_explore/normal --minutes 20 --emit-truth landing_explore/truth_normal.json` | 10:48:20 to 11:08:24 |
| Replay | `python event_generator.py --replay landing_explore/normal --out landing_explore/normal` | 11:08:24 to 11:09:50 |
| Flash sale | `python event_generator.py --cohort cohort_1 --out landing_explore/flash --minutes 5 --flash-sale --emit-truth landing_explore/truth_flash.json` | 10:48:20 to 10:53:20 |
| Partial-write watch | `python tools/watch_partial_writes.py landing_explore/partial --seconds 75` during a `--no-wait --max-batches 1500` run | 10:52:49 |

- **Analysis tools.** [`tools/inspect_schema.py`](../tools/inspect_schema.py) (raw column-by-column profile, independent of the pipeline's code), [`tools/analyse_feed.py`](../tools/analyse_feed.py) (line reconciliation and defect counts) and [`tools/revenue_impact.py`](../tools/revenue_impact.py) (effect of each defect if unhandled). The last two use [`jobs/core/parsing.py`](../jobs/core/parsing.py), the same rules the pipeline and the reconciler use.
- **Outputs.** [normal](../evidence/feed_analysis_normal.md) · [normal + replay](../evidence/feed_analysis_normal_plus_replay.md) · [flash](../evidence/feed_analysis_flash.md) · [revenue impact](../evidence/revenue_impact_normal_plus_replay.md) · [partial-write watch](../evidence/partial_watch.txt) · per-file JSON in `evidence/`.
- **Percentages.** All are of the normal run's 31,657 data rows unless stated otherwise.

## Schema inspection

What each column actually contains, from the raw text alone. Run on 2026-12-18, after the rules below were written, on the same samples they were built from; it confirms them and adds the points at the end. No cleaning, no type conversion, and not the pipeline's parsing code, so it is an independent check on it. Produced by [`tools/inspect_schema.py`](../tools/inspect_schema.py), output in [evidence/schema_inspection.md](../evidence/schema_inspection.md). The figures below are the normal run (31,657 data rows); the flash sale has the same columns, values and formats at similar rates.

**File structure.** The documented header (12 columns) is on 391 of 400 files; 9 have none. 6 headers carry a 13th column, `ab_variant`, which appears on 477 rows. 31,101 rows have the expected 12 fields and 79 have 4 to 11, all cut short at the end. No blank lines and no row with more than 13 fields. 113 values are quoted because they contain a comma (`"Accra, Greater Accra"` and the other 71 suffixed cities, and `"1,240.00"` ×41).

| Column | Lands in (`raw_events`) | Blank | What the raw values are | Covered by |
|---|---|---:|---|---|
| `event_id` | `event_id`, primary key | 0 | All 31,657 are `e-` + 13 hex. 31,324 distinct: 333 rows repeat an earlier id (329 duplicates among valid rows = 228 exact + 101 re-sent, plus 4 repeats on rows quarantined first) | F-01, F-14 |
| `event_time` | `event_time` (+ `event_date`) | 19 | Four shapes: `YYYY-MM-DD HH:MM:SS` 25,276; ISO `…T…+00:00` 4,098; 13-digit epoch ms 1,726; `DD/MM/YYYY HH:MM` 519. Plus `not_a_date` ×19. **51 of the first shape are impossible dates** (`0000-00-00 00:00:00` ×30, `2026-13-45 99:99:99` ×21): right shape, wrong value | F-05, F-06 |
| `session_id` | `session_id` | 127 | `s-` + 10 hex otherwise | F-13 |
| `customer_id` | `customer_id` (NULL = guest) | 13,387 (42.3%) | `c-` + 6 digits otherwise | "Looked wrong": guests |
| `product_id` | `product_id` + `product_known` | 126 | All integers; 31,422 inside the 9001–9026 catalogue, 97 outside (up to 59,891) | F-11 |
| `category` | `category` | 0 | 9 spellings of 4 categories: case variants, `phones & accessories`, and `Groceries ` with a trailing space (29) | F-10 |
| `event_type` | `event_type` (3 allowed) | 0 | 11 spellings: views 4 (`view`, `product_view`, `View`, `PAGE_VIEW`), carts 3, purchases 4 (`purchase`, `PURCHASE`, `Purchase`, `checkout`) | F-03 |
| `quantity` | `quantity` (> 0) | 0 | All integers: 1 ×30,127, 2 ×844, 3 ×363, 5 ×105, and 0 / −1 / −2 ×175. Never 4 | F-07 |
| `unit_price` | `unit_price_ghs` + `price_raw` | 41 | 31,040 with 2 decimals; 362 integers; 159 not numbers (`GHS 240.00` ×49, `1,240.00` ×41, `null` ×35, `N/A` ×34) | F-02, F-08 |
| `currency` | `currency_raw` | 0 | Only `GHS` (31,228) and `GHp` (365). **Every integer price is on a `GHp` row and no `GHS` price is an integer**: the currency column reliably marks pesewas | F-02 |
| `device` | `device` | 0 | 4 values: `android` (50%), `desktop`, `mobile_web`, `ios`. Clean | none needed |
| `city` | `city` | 0 | 9 cities, each also seen with `, Greater Accra` appended (72 rows) | F-12; Lagos under "Looked wrong" |
| `ab_variant` (13th) | `ab_variant` | 158 of 477 | `A` or `B` | F-09 |

**What the inspection added to the findings:**
- **A shape check is not enough for dates.** 51 impossible timestamps have a perfectly normal shape; only a strict parse of each value catches them. The pipeline parses strictly (F-06).
- **The price unit can be trusted from the currency column.** The 362 integer prices and the `GHp` rows line up exactly; 3 `GHp` rows have an unusable price instead. Converting by currency, not by guessing from size, is safe (F-02).
- **Lines must be split as CSV, not on commas.** The 113 quoted values contain a comma; splitting on `,` would shift every later column on those rows. The parser uses a CSV reader (`split_line` in `jobs/core/parsing.py`).
- **`device` and the ids are clean.** Every `event_id`, `session_id` and `customer_id` present has its documented shape, so no id rule beyond "blank" is needed.

## Reconciliation

**Normal run (400 files).** First arrival wins; validation runs before dedup, which is the same order as the pipeline.

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Physical lines in 400 files | 32,048 | | `wc -l` equivalent over all files |
| Header lines dropped | 31,657 | −391 | 400 files − 9 headerless files (F-09) |
| Blank lines dropped | 31,657 | 0 | none present |
| **Data rows** | **31,657** | | Matches the generator manifest on all 400 files |
| Quarantined: `bad_timestamp` | 31,568 | −89 | invalid or empty timestamp (F-06) |
| Quarantined: `truncated_row` | 31,489 | −79 | fewer than 12 fields (F-09) |
| Quarantined: `purchase_bad_quantity` | 31,481 | −8 | purchase with quantity 0, −1 or −2 (F-07) |
| Quarantined: `purchase_unpriceable` | 31,474 | −7 | purchase with no usable price (F-08) |
| Duplicate: exact copy in the same file | 31,246 | −228 | same `event_id`, same payload (F-01) |
| Duplicate: re-sent old `event_id` | 31,145 | −101 | old id on another row's payload (F-01) |
| **Valid unique events** | **31,145** | | 98.38% of data rows |

**Replay (200 files re-uploaded), the increment on top of the normal run.**

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Physical lines added | 16,216 | | 48,264 total − 32,048 |
| Header lines dropped | 16,018 | −198 | the replay copies files as-is |
| **Data rows added** | **16,018** | | |
| Quarantined again under new file names | 15,929 | −89 | 41 timestamp, 39 truncated, 6 qty, 3 price |
| Duplicate: identical row already loaded | 50 | −15,879 | the replay itself (F-01) |
| Duplicate: re-sent old `event_id` | 0 | −50 | re-sent rows inside replayed files |
| **New valid unique events** | **0** | | 31,145 before and after the replay |

**Flash sale (100 files).** 18,540 physical − 98 headers = 18,442 data rows. Those split into 18,263 valid unique + 51 exact + 23 re-sent + 105 quarantined (52 timestamp, 44 truncated, 7 qty, 2 price). The sum is exact.

Re-sent ids whose original was quarantined, which the rules would insert as new events: **0** in all three sets.

## Findings, ranked by risk

Ranked by danger to revenue and to Finance's exact daily purchase match.

**By category** (what kind of problem, so a reader can see the pattern; ranking by risk is below):

| Category | What it means | Findings |
|---|---|---|
| Duplication | The same event arrives more than once | F-01 (Critical); F-14 (test environment only) |
| Units and formats | Right information, written in a different unit or format | F-02 (Critical), F-06 (High) |
| Inconsistent labels | One thing spelled several ways | F-03 (Critical), F-10, F-12 (Low) |
| Delivery and timing | When and how files and events arrive | F-04, F-05 (High) |
| Invalid or missing values | A value that can't be true, or is absent | F-07, F-08 (Medium), F-13 (Low) |
| File structure | The shape of a file or row | F-09 (Medium) |
| Reference data | A value outside the known catalogue | F-11 (Low) |

### F-01: Duplicate events (replayed files, re-sent ids, exact copies) — Severity: Critical

- **Category:** Duplication
- **What it is:** Three kinds of duplicate, all with an `event_id` already seen:
  1. **Exact copies** inside a batch. 22% of batches get 1–4.
  2. **Re-sent ids.** An `event_id` emitted at least 200 events earlier is attached to a copy of a current row and lands in a later file. 14% of batches get 1–3.
  3. **Replays.** `--replay` re-writes the last half of the folder under **new file names**: last month's outage.
- **How I detected it:** First sighting of each `event_id` in landing order (file mtime, then name, then line). Each repeat was classified by comparing its 11 payload fields with the first copy and checking for the same file.
- **Scale:**
  - Exact copies: 228 (0.72%).
  - Re-sent ids: 101 (0.32%).
  - Replay: 15,879 of 16,018 replayed rows (the rest are quarantined or re-sent).
- **Effect on the client's number:** Purchases **+445 (+51%)**, revenue **+GHS 928,491 (+49%)**. That's replay +GHS 918,370, exact +GHS 7,418 and re-sent +GHS 2,703. It is unbounded: a bigger re-upload means a bigger error.
- **What I did about it:**
  - `event_id` is the primary key of the raw events table, and every insert is `ON CONFLICT DO NOTHING`, so dedup covers **all history**, not a batch or a time window.
  - Within one micro-batch, the copy with the earliest (landed time, file, line) is kept, deterministically, which matches the reconciler.
  - A re-sent row is dropped, not kept: its payload belongs to another event that is present under its own id.
- **Residual risk:**
  - Spark's own record of seen files doesn't help, because replayed files have new names.
  - A watermark-bounded dedup would forget ids hours before a replay arrives.
  - The PK has no such limits. If a re-sent id's *original* had been quarantined, the re-send would be inserted as a new event. That happened 0 times here, and the reconciler reports it if it ever does.

### F-02: Prices in pesewas (`currency = GHp`) — Severity: Critical

- **Category:** Units and formats
- **What it is:** About 1.1% of rows give `unit_price` as integer pesewas with `currency = GHp`.
- **How I detected it:** Each product has exactly one GHS price across all rows (26/26 products). For **355/355** checkable GHp rows, value ÷ 100 equals that price exactly.
- **Scale:** 362 rows (1.14%), 11 of them purchases.
- **Effect on the client's number:** Read as cedis, 11 purchases add **GHS 3,229,029 (+170%)** to revenue.
- **What I did about it:** Normalise: ÷100 when `currency = GHp`. Valid data; never dropped.
- **Residual risk:** A third currency code would fail the price rule. Purchases go to quarantine and are visible there; they are not silently mis-valued.

### F-03: Event types in 11 spellings — Severity: Critical

- **Category:** Inconsistent labels
- **What it is:** `view` / `View` / `PAGE_VIEW` / `product_view`; `add_to_cart` / `cart_add` / `AddToCart`; `purchase` / `Purchase` / `PURCHASE` / `checkout`.
- **How I detected it:** Distinct-value count of `event_type`: `view` 13,165, `product_view` 4,506, `View` 4,488, `PAGE_VIEW` 4,454, `add_to_cart` 2,431, `cart_add` 881, `AddToCart` 806, `purchase` 468, `PURCHASE` 154, `Purchase` 141, `checkout` 131.
- **Scale:** 15,561 rows (49.2%) aren't one of the three canonical spellings.
- **Effect on the client's number:** An exact `= 'purchase'` filter misses 413 of 867 purchases, **−GHS 881,275 (−46.5%)**. The breakdown: `Purchase` −18.6%, `PURCHASE` −16.6%, `checkout` −11.3%. Views and carts are undercounted the same way.
- **What I did about it:** Lower-case and trim, then map to `view` / `add_to_cart` / `purchase`. An unknown spelling → quarantine `unknown_event_type` (0 seen; a guard).
  - **`checkout` is a purchase.** **121 of 124** checkouts (97.6%) follow an `add_to_cart` of the same product in the same session, the same rate as `purchase` (443 of 454, 97.6%). Checkout is the order-confirmation step of the funnel.
- **Residual risk:** A new spelling in production would be quarantined, not lost, and would show up in the quarantine report the same day.

### F-04: Files readable before they are fully written — Severity: High

- **Category:** Delivery and timing
- **What it is:** About 2% of files are written straight to their final name with `copyfile` instead of an atomic rename. A reader can list them half-written. The other 98% use a hidden `.partial` temp file, which Spark ignores because of the leading dot.
- **How I detected it:** I read the generator code, then polled the folder **636 times a second** during a 1,500-file run.
- **Scale:**
  - **3 of 1,500 files** were seen at **0 bytes** under their final name before filling.
  - 880 `.partial` temp files were observed, which is expected.
- **Effect on the client's number:** If a micro-batch lists the file at that instant, it reads nothing or a cut-off tail, marks the file as done, and never reads it again. Those rows are **silently lost**. It is the only defect a dedup key can't fix.
- **What I did about it:**
  1. The pipeline logs data rows per file.
  2. The reconciler re-reads every landed file, compares, and with `--repair` inserts missing rows through the same idempotent path.
  3. A cut-off last line is caught as `truncated_row`, not mis-parsed.
- **Residual risk:** The window is milliseconds against a 3 s file interval, so the risk is low, but it is real until the reconciler has run. The production write method is unknown (see Could not verify).

### F-05: Late events, up to 30 hours — Severity: High

- **Category:** Delivery and timing
- **What it is:** Event time is well before landing time.
  - About 3% of events are 2–24 minutes late.
  - About 0.4% are 2–30 **hours** late, so they cross midnight.
- **How I detected it:** Lateness = file modification time − `event_time`, over valid unique rows.

  | Lateness | Rows | % |
  |---|---:|---:|
  | 0–30 s (normal: event time is up to 25 s before the batch) | 29,701 | 95.36% |
  | 30 s – 2 min | 367 | 1.18% |
  | 2–25 min | 946 | 3.04% |
  | 25 min – 2 h | 0 | 0.00% |
  | 2–30 h | 128 | 0.41% |
  | over 30 h | 0 | 0.00% |

- **Scale:**
  - Maximum lateness is exactly 30.00 h.
  - 86 rows (0.28%) land on a different UTC date from their event.
- **Effect on the client's number:** A daily purchase total taken at midnight misses about 0.4% of the day's orders, about 16 of 4,000, still to arrive. It won't match Finance. A pipeline that drops late rows undercounts windows permanently.
- **What I did about it:**
  - Raw events accept **any** lateness; the PK makes that safe.
  - The late event's 1-minute window is recomputed when it lands.
  - Day D is labelled provisional until **D+2 07:00 UTC** (end of D + 30 h tail + 1 h margin), then final. Design in ADR-003.
  - Landed time comes from the file's modification time, never from the file-name stamp. That stamp is local wall-clock time, while event times are UTC; on this UTC host they agree within 0–1 s.
- **Residual risk:** An event later than 30 h would change a "final" day. It is still stored and reported as a correction to that day, never silently added to today.

### F-06: Four timestamp formats, plus invalid timestamps — Severity: High

- **Category:** Units and formats
- **What it is:**

  | Format | Rows |
  |---|---:|
  | `YYYY-MM-DD HH:MM:SS` | 25,225 |
  | ISO `…T…+00:00` | 4,098 |
  | epoch **milliseconds** | 1,726 (5.45%) |
  | `DD/MM/YYYY HH:MM`, day first, minute precision | 519 (1.64%) |
  | invalid: `2026-13-45 99:99:99`, `0000-00-00 00:00:00` | 51 |
  | invalid: `""` | 19 |
  | invalid: `not_a_date` | 19 |

- **How I detected it:** Pattern-matched every `event_time`, then parsed each pattern strictly.
- **Scale:** 2,245 rows (7.1%) in the two formats a default parser gets wrong (epoch ms, DD/MM). 89 invalid (0.28%), 2 of them purchases.
- **Effect on the client's number:**
  - Epoch ms read as seconds lands tens of thousands of years ahead.
  - A month-first parse of DD/MM fails on days 13–31 (today is the 17th, so it fails on every such row). On days 1–12 of every month it **silently swaps day and month**.
  - 11 purchases are in DD/MM.
- **What I did about it:**
  - Each of the four patterns is parsed explicitly, and DD/MM day first; no library guessing. All times are UTC.
  - Minute precision floors to the start of the event's own minute, so 1-minute windows are unaffected.
  - Invalid → quarantine `bad_timestamp`.
- **Residual risk:** A fifth format would be quarantined and visible, not mis-dated.

### F-07: Purchase with quantity 0, −1 or −2 — Severity: Medium

- **Category:** Invalid or missing values
- **What it is:** Quantity is replaced with 0, −1 or −2 on about 0.5% of rows of **every** type.
- **How I detected it:** Quantity distribution by event type: views 145 of 26,602 (0.55%), carts 22 of 4,118 (0.53%), purchases 8 of 894 (0.89%).
- **Scale:** 175 rows (0.55%), 8 of them purchases.
- **Effect on the client's number:** Counted as-is, negative units subtract **GHS 28,088 (−1.5%)** from revenue. On normal + replay it's 14 rows and −GHS 54,135.
- **What I did about it:** The same rate on views, which can't be returned, shows this is corruption, not returns. There's no refund event and no link to an earlier order, so I don't invent a returns model.
  - **Purchases** → quarantine `purchase_bad_quantity`.
  - Views and carts still happened, so they still count, with quantity stored as NULL (confirmed with the requester).
- **Residual risk:** If production ever sends real returns this way, they'd sit in quarantine rather than reduce revenue. That's visible and fixable, not silent.

### F-08: Unparseable prices — Severity: Medium

- **Category:** Invalid or missing values
- **What it is:** `unit_price` is `""`, `N/A`, `null`, `GHS 240.00` or `1,240.00`.
- **How I detected it:** Price pattern check. Then I compared the "repairable-looking" values against each product's one true price.
- **Scale:** 200 rows (0.63%), 7 of them purchases.
- **Effect on the client's number:**
  - A purchase without a price can't be valued for Finance.
  - `GHS 240.00` / `1,240.00` look fixable by stripping the prefix or comma, but they are fixed literals: in **0 of 90** rows does 240.00 or 1,240.00 equal the product's real price. "Repairing" them would put wrong revenue into Finance's numbers (−GHS 5,147 on the one such purchase).
- **What I did about it:**
  - **Purchases** → quarantine `purchase_unpriceable`. None are repaired.
  - Views and carts count with price NULL. The raw text is kept in `price_raw`.
- **Residual risk:** 15 purchase rows (8 qty + 7 price, 1.7% of purchase rows) can't be valued from the feed. If they're real orders, Finance has them and we don't. The daily match is therefore stated as **our purchases + quarantined purchase rows = Finance**. Each quarantined row is kept with file and line so it can be chased.

### F-09: File structure: no header, extra column, truncated rows — Severity: Medium

- **Category:** File structure
- **What it is:**
  1. Some files have no header row.
  2. Some have a 13th column, `ab_variant`.
  3. Some rows are cut short (4–11 fields).
- **How I detected it:** Checked whether each file's first line starts with `event_id,`, then counted fields per row with a CSV-aware split.
- **Scale:**
  - Headerless: 9 of 400 files (2.25%).
  - 13-column: 6 files, 477 rows.
  - Truncated: 79 rows (0.25%).
- **Effect on the client's number:**
  - Reading with `header=true` silently discards the first real row of every headerless file.
  - Schema inference mis-types or fails on mixed widths.
  - Truncated rows shift values into the wrong columns.
- **What I did about it:**
  - Files are read as text, and header lines are dropped **by content**.
  - Splitting is CSV-aware, so `"Accra, Greater Accra"` stays one field.
  - 12 or 13 fields are accepted, with `ab_variant` kept. Fewer than 12 → quarantine `truncated_row`.
- **Residual risk:** A 13-column row truncated to exactly 12 fields looks valid. It loses only `ab_variant`, which no metric uses.

### F-10: Category spelling — Severity: Low

- **Category:** Inconsistent labels
- **What it is:** `phones & accessories` (37), `Phones and accessories` (33), `fashion` (32), `Groceries ` with a trailing space (29), `PHONES AND ACCESSORIES` (26).
- **How I detected it:** Distinct values of `category`.
- **Scale:** 157 rows (0.50%).
- **Effect on the client's number:** The scoreboard shows 9 categories instead of 4, and each real category undercounts by about 0.5%.
- **What I did about it:** Lower-case, trim, `&` → `and`, collapse spaces, then match the 4 canonical names. Unrecognised → quarantine `unknown_category` (0 seen).
- **Residual risk:** None measured.

### F-11: `product_id` blank or outside the catalogue — Severity: Low

- **Category:** Reference data
- **What it is:** `product_id` is blank, or 50000–59999. The catalogue is 9001–9026.
- **How I detected it:** Range check on `product_id`.
- **Scale:** Blank 126 (0.40%); out of range 97 (0.31%).
- **Effect on the client's number:** None on category counts, because category and price are present and real. Product-level reports would show unknown SKUs.
- **What I did about it:** Keep the row and count it. Flag `product_known = false` so a product report can exclude it. Views of unknown products still count.
- **Residual risk:** If these turn out to be test traffic in production, they'd inflate counts by about 0.7%. Not verifiable here.

### F-12: City with `", Greater Accra"` suffix — Severity: Low

- **Category:** Inconsistent labels
- **What it is:** The suffix is appended to **any** city, including `Lagos, Greater Accra` (8 rows), so it's junk, not a region.
- **How I detected it:** Distinct values of `city`.
- **Scale:** 72 rows (0.23%).
- **Effect on the client's number:** City breakdowns gain fake cities.
- **What I did about it:** Keep the text before the first comma.
- **Residual risk:** None.

### F-13: Blank `session_id` — Severity: Low

- **Category:** Invalid or missing values
- **What it is:** Empty session id.
- **How I detected it:** Null count.
- **Scale:** 127 rows (0.40%).
- **Effect on the client's number:** None on counts. The funnel (view → cart → purchase per shopper) can't place these rows.
- **What I did about it:** Keep, with session NULL.
- **Residual risk:** Funnel conversion rates are computed on 99.6% of rows.

### F-14: The simulator re-uses event ids across runs of the same cohort — Severity: High for testing, none in production

- **Category:** Duplication (test environment only)
- **What it is:** The cohort name is the generator's only random seed.
- **How I detected it:**
  - Two 3-batch runs of `cohort_1`: **263 of 263** ids identical, with different timestamps.
  - The 20-minute normal and the flash runs: **2,073 shared ids (about 11%)**, each with a different payload.
- **Scale:** Every second run of the same cohort.
- **Effect on the client's number:** Feeding a second run into the same database makes most of its rows look like duplicates. The scoreboard appears frozen while the pipeline is healthy.
- **What I did about it:** Every measured run (latency, load-test steps, drill rehearsals) starts from a clean database and checkpoint. The runbook warns that restarting the generator into a live pipeline re-sends old ids.
- **Residual risk:** None in production, where ids are unique.

**Related, not a defect:** A replayed file repeats its malformed lines under a new name, so the quarantine table (keyed on file + line) gains rows: 89 in this replay. They're kept so every physical line is accounted for, and a stored hash of each line lets reports count distinct bad lines.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Blank `customer_id`: 13,387 rows (42.3%) | Looks like missing data | Guest shoppers. The generator gives 42% of new sessions no account. Dropping them would remove 42% of all activity |
| City `Lagos`: 3,198 rows (10.1%) | Not a Ghanaian city | Real cross-border shoppers. Same share as each Ghanaian city in the feed |
| Prices in pesewas | Values 100× too large | A different unit: 355/355 equal the GHS price × 100. Converted (F-02) |
| Views always quantity 1 | Quantity looks unused | A view is one look. 26,457 of 26,602 are 1; the other 145 are the corruption in F-07 |
| Sequence numbers: first file is `000002`; the replay continues at 402–601 with old content | Looks like a missing first file and out-of-place numbers | The counter increments before writing. No gaps in 2..401. Sequence is a file counter, not an event key; dedup is by `event_id` |
| Lateness of −0.1 ms on 3 epoch-ms rows | Event "after" it landed | Gap between Python's clock and the filesystem's timestamp resolution, under 1 ms |

## Could not verify

- **The production feed.** Every rate here comes from the simulator. The real feed may have other defects, other spellings or other rates. The rules quarantine anything unrecognised rather than guessing, so new problems show up as quarantine growth.
- **Finance's data.** I had no Finance ledger. Whether Finance counts `checkout` as an order, uses the UTC day, and holds the 15 unvalued purchase rows is assumed, not checked.
- **How production writes files.** Whether production uses atomic renames, and how often a file is visible half-written. 3 of 1,500 was measured on this laptop's disk only.
- **Unknown products (F-11).** Whether out-of-catalogue products are real items, test traffic or a catalogue lag.
- **Lateness beyond 30 hours.** The simulator caps it at 30 h; production might not.
- **`ab_variant`.** What it means; it's kept but unused.
