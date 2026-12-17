# Data findings: the Kloud Kart shopper-event feed

**Cohort:** `cohort_1`. **Machine:** see [machine.md](machine.md) (analysis is plain Python on the host; no timing claims are made here).

## How the findings were produced

| Run | Command | When (UTC) | Output |
|---|---|---|---|
| Normal, 20 min | `python event_generator.py --cohort cohort_1 --out landing_explore/normal --minutes 20 --emit-truth landing_explore/truth_normal.json` | 2026-12-17 10:48:20 to 11:08:24 | 400 files, 31,657 rows |
| Replay | `python event_generator.py --replay landing_explore/normal --out landing_explore/normal` | 11:08:24 to 11:09:50 | 200 files re-uploaded under new names |
| Flash sale, 5 min | `python event_generator.py --cohort cohort_1 --out landing_explore/flash --minutes 5 --flash-sale --emit-truth landing_explore/truth_flash.json` | 10:48:20 to 10:53:20 | 100 files, 18,442 rows |
| Partial-write watch | `python tools/watch_partial.py landing_explore/partial --seconds 75` during `--no-wait --max-batches 1500` (cohort `partialtest`) | 10:52:49 | [evidence/partial_watch.txt](evidence/partial_watch.txt) |

Analysis: [`tools/analyse_feed.py`](../tools/analyse_feed.py) and [`tools/revenue_impact.py`](../tools/revenue_impact.py), both built on the shared rules in [`jobs/parsing.py`](../jobs/parsing.py), the same rules the pipeline and the reconciler use. Full outputs:
[normal](evidence/feed_analysis_normal.md) · [normal + replay](evidence/feed_analysis_normal_plus_replay.md) · [flash](evidence/feed_analysis_flash.md) · [revenue impact](evidence/revenue_impact_normal_plus_replay.md) · per-file JSON next to each.

The generator's hidden `--emit-truth` manifest was used **only** to check my own counts. It agrees with my per-file data-row count and header flag on **all 400 normal and 100 flash files**. The pipeline never reads it.

Percentages below are of the normal run's **31,657 data rows**, unless stated otherwise.

---

## 1. Row reconciliation, top to bottom

Every physical line lands in exactly one bucket. Precedence is the same as the pipeline: a row is validated first (quarantine wins), then valid rows are deduplicated on `event_id`, and the first arrival wins.

| Line class | Normal run | % data rows | Normal + replay | % data rows |
|---|---:|---:|---:|---:|
| **Physical lines** | **32,048** | | **48,264** | |
| − header lines | 391 | | 589 | |
| − blank lines | 0 | | 0 | |
| **= Data rows** | **31,657** | 100.00% | **47,675** | 100.00% |
| Valid unique events | 31,145 | 98.38% | **31,145** | 65.33% |
| Duplicate: exact copy in the same file | 228 | 0.72% | 228 | 0.48% |
| Duplicate: re-sent old `event_id`, other payload | 101 | 0.32% | 151 | 0.32% |
| Duplicate: identical row in a replayed file | 0 | 0.00% | 15,879 | 33.31% |
| Quarantined: `bad_timestamp` | 89 | 0.28% | 130 | 0.27% |
| Quarantined: `truncated_row` | 79 | 0.25% | 118 | 0.25% |
| Quarantined: `purchase_bad_quantity` | 8 | 0.03% | 14 | 0.03% |
| Quarantined: `purchase_unpriceable` | 7 | 0.02% | 10 | 0.02% |
| **Sum of buckets** | **31,657 ✓** | | **47,675 ✓** | |

Checks:
- Physical = header + blank + data holds for both sets. Header lines = 400 files − 9 headerless = 391.
- The replay added 16,018 data rows and **zero** new valid events (31,145 before and after): 15,879 replayed rows + 50 re-sent ids + 89 quarantined lines.
- Re-sent ids whose first occurrence had been quarantined: **0**. Such a re-send would be inserted as a new event, which the rule makes possible but this data never triggers.
- The flash run reconciles the same way: 18,442 = 18,263 valid unique + 51 exact + 23 re-sent + 52 + 44 + 7 + 2 quarantined.
- The per-file reconciliation (physical / header / data / valid / dup / quarantined for each of the 600 files) is in `evidence/feed_analysis_*.json` → `per_file`.

## 2. Findings ranked by danger to revenue and to Finance's exact daily match

"Effect if uncaught" is **measured** by [`tools/revenue_impact.py`](../tools/revenue_impact.py) on the normal (+ replay) run. The correct baseline is **867 purchases, GHS 1,895,954.49**.

| Rank | Finding | Rows (normal run) | Effect if uncaught | Handling rule |
|---|---|---|---|---|
| 1 | Duplicates: replayed files, re-sent ids, exact copies | replay 15,879 (+33%); re-sent 101 (0.32%); exact 228 (0.72%) | Purchases **+445 (+51%)**, revenue **+GHS 928,491 (+49%)**. Unbounded: it grows with the size of the re-upload | **Deduplicate** on `event_id` across all history (PK + `ON CONFLICT DO NOTHING`) |
| 2 | Prices in pesewas (`currency = GHp`) | 362 (1.14%) | Read as cedis, **11 purchases inflate revenue by GHS 3.23 M (+170%)** | **Normalise**: ÷100 when `currency = GHp` |
| 3 | Event-type spellings | 15,561 non-canonical (49.2%) | An exact `= 'purchase'` filter misses **413 of 867 purchases (−46.5% revenue)**, and the same for views/carts | **Normalise**: map 11 spellings to 3 types |
| 4 | Partial (non-atomic) file writes | about 2% of files by design; **3 of 1,500 caught visible at 0 bytes** | A file read while incomplete is marked "seen" and never re-read, so its rows are **silently lost** | **Mitigate**: per-file row log + reconciler repairs missing rows idempotently |
| 5 | Late events, up to 30 h | 2–25 min: 946 (3.04%); 2–30 h: 128 (0.41%); cross midnight: 86 (0.28%) | A daily total closed at midnight misses events still to arrive. Windowed counts are wrong if late rows are dropped | **Accept** at any lateness; recompute the affected window; a day is final at D+2 07:00 UTC |
| 6 | Timestamp formats (4) and invalid timestamps | epoch ms 1,726 (5.45%); DD/MM 519 (1.64%); invalid 89 (0.28%) | Epoch ms read as seconds lands tens of thousands of years in the future. DD/MM read month-first swaps day and month on days 1–12. 2 purchases have unusable times | **Normalise** 4 formats; **quarantine** invalid |
| 7 | Purchase with unusable quantity (0, −1, −2) | 8 purchases (175 rows of all types, 0.55%) | Negative units subtract revenue: **−GHS 28,088 (−1.5%)** | **Quarantine** purchases; views/carts kept with quantity NULL |
| 8 | Unparseable price (`""`, `N/A`, `null`, `GHS 240.00`, `1,240.00`) | 200 rows (0.63%), of which 7 purchases | Purchase can't be valued. "Repairing" the `240` literals gives a **wrong** price (0 of 90 match the real price) | **Quarantine** purchases; views/carts kept with price NULL |
| 9 | File structure: no header, 13th column, truncated rows | headerless 9/400 files (2.25%); 13-column 6 files (477 rows); truncated 79 rows (0.25%) | `header=true` eats the first data row of each headerless file. Schema inference misreads or crashes. Truncated rows shift columns | Read as text, drop header lines by content, CSV-aware split, accept 12–13 fields, **quarantine** < 12 |
| 10 | Category case, spacing and `&` | 157 (0.50%) | Scoreboard splits into 9 categories, so "Phones" undercounts by about 1% | **Normalise** to the 4 canonical names |
| 11 | `product_id` blank or outside 9001–9026 | blank 126 (0.40%); 50000–59999: 97 (0.31%) | No effect on category counts (category is present); product-level reports show unknown SKUs | **Accept**, keep the row, flag `product_known = false` |
| 12 | City with `", Greater Accra"` suffix | 72 (0.23%) | City breakdowns gain fake values like `"Lagos, Greater Accra"` | **Normalise**: keep the text before the comma |
| 13 | Blank `session_id` | 127 (0.40%) | Funnel (view → cart → buy) analysis loses those rows; counts unaffected | **Accept**, keep the row, NULL session |

Measured detail for ranks 1–3 and 7 (normal + replay, from [revenue_impact](evidence/revenue_impact_normal_plus_replay.md)):

| Defect if unhandled | Purchase rows | GHS effect | % of revenue |
|---|---:|---:|---:|
| Pesewa price read as cedis | 11 | +3,229,028.55 | +170.31% |
| Replayed file rows counted again | 435 | +918,369.88 | +48.44% |
| `Purchase` missed by exact match | 137 | −352,582.19 | −18.60% |
| `PURCHASE` missed by exact match | 152 | −314,790.18 | −16.60% |
| `checkout` missed by exact match | 124 | −213,902.60 | −11.28% |
| Negative/zero quantity purchases counted | 14 | −54,134.76 | −2.86% |
| Exact copies in the same file counted | 9 | +7,418.07 | +0.39% |
| Re-sent old ids counted | 1 | +2,702.68 | +0.14% |

Why duplicates are ranked first even though the pesewa error is larger in this sample: the pesewa error is a deterministic conversion, caught by one rule. The duplicate error grows with every re-upload, it is the failure Nana has already lived through, and double-counting is what she fears most.

## 3. Each finding in detail

### 3.1 Duplicates (rank 1)
- **Detection.** First sighting of each `event_id` in landing order, then each repeat classified by comparing its 11 payload fields with the first copy and checking whether it's in the same file.
- **Source in the generator.** About 22% of batches append 1–4 copies of a row from the same batch (exact). About 14% append 1–3 rows that copy a *current* row's payload but carry an `event_id` emitted at least 200 events earlier (re-sent). `--replay` re-writes the last half of the folder's files under **new names**.
- **Why the obvious defences fail.** Spark's file source remembers file *names*, so a replay under new names passes straight through. A watermark-bounded dedup (`dropDuplicatesWithinWatermark`) forgets ids after the watermark, and a replay of a whole afternoon arrives hours later. A re-sent row has a fresh `event_time`, so a time-based dedup treats it as new.
- **Rule.** `event_id` is the primary key of `raw_events`. Insert with `ON CONFLICT DO NOTHING`, and first arrival wins. Within one micro-batch, the copy from the earliest (landed time, file, line) is kept, deterministically, matching the reconciler.
- **Why keep the first copy and drop a re-sent row?** The re-sent row's payload belongs to another event that is itself present under its own id. Keeping the re-send would count that payload twice.

### 3.2 Pesewa prices (rank 2)
- **Detection.** 362 rows have `currency = GHp` and an integer price. Each product has exactly one GHS price across all rows (26/26 products). For **355/355** checkable GHp rows, value ÷ 100 equals that price exactly.
- **Rule.** Valid; convert to GHS. Never drop.

### 3.3 Event-type spellings (rank 3)
- **Distribution.** `view` 13,165, `product_view` 4,506, `View` 4,488, `PAGE_VIEW` 4,454, `add_to_cart` 2,431, `cart_add` 881, `AddToCart` 806, `purchase` 468, `PURCHASE` 154, `Purchase` 141, `checkout` 131.
- **Rule.** Lower-case and trim, then map: {view, page_view, product_view} → view; {add_to_cart, cart_add, addtocart} → add_to_cart; {purchase, checkout} → purchase. Anything else → quarantine `unknown_event_type` (0 rows seen, kept as a guard).
- **Why `checkout` is a purchase.** It behaves exactly like a purchase in the data: **121 of 124** checkouts (97.6%) follow an `add_to_cart` of the **same product in the same session**, against 443 of 454 (97.6%) for `purchase`. In the funnel, checkout *is* the order-confirmation step. Treating it as a fourth type would drop 14% of revenue from Finance's numbers.

### 3.4 Partial writes (rank 4)
- **Source.** For about 2% of files the generator writes the temp file and then `shutil.copyfile`s it to the final name, which is visible while being written. The other 98% use an atomic rename.
- **Evidence.** Polling the folder 636 times a second during a 1,500-file run, I saw **3 files at 0 bytes** under their final `events_*.csv` name before they filled ([partial_watch.txt](evidence/partial_watch.txt)). I also saw 880 `.partial` temp files, which Spark ignores because hidden files (leading `.`) are skipped.
- **Risk.** If a micro-batch lists the file at that instant, Spark reads 0 rows or a truncated tail, records the file as processed, and never reads it again. Those rows are lost silently. At a 3 s file interval and about a 5 s trigger, the window is milliseconds, so the risk is low but not zero, and it is the only defect a dedup key can't fix.
- **Mitigation.**
  1. The job writes a per-file row count to `file_ingest_log`.
  2. `reconcile.py` re-reads every landed file, compares, and with `--repair` inserts missing rows through the same idempotent path (`ON CONFLICT DO NOTHING`, scoreboard recompute).
  3. A truncated last line is caught by the `truncated_row` rule, not mis-parsed.

  The residual risk goes in the memo as something not verifiable on the production feed.

### 3.5 Late data (rank 5)
- **Detection.** Lateness = file modification time − `event_time`, over valid unique rows.

  | Lateness | Rows | % |
  |---|---:|---:|
  | 0–30 s (normal jitter: event time is up to 25 s before the batch) | 29,701 | 95.36% |
  | 30 s – 2 min | 367 | 1.18% |
  | 2–25 min (generator: 3%, 2–24 min) | 946 | 3.04% |
  | 25 min – 2 h | 0 | 0.00% |
  | 2–30 h (generator: 0.4%, 2–30 h in whole hours) | 128 | 0.41% |
  | over 30 h | 0 | 0.00% |

  Maximum is 30.00 h. 86 rows (0.28%) have an event date different from their landing date. 3 epoch-ms rows show lateness of −0.1 ms: the gap between Python's clock and the filesystem's timestamp resolution, not a defect.
- **Effect.** On a full day, about 0.4% of purchases (about 16 of 4,000 orders) arrive hours late, and most of those land after midnight. A total taken at midnight will not match Finance.
- **Rule.** Raw events accept any lateness (the PK makes dedup global, so lateness can never double-count). Each late event's 1-minute window is recomputed when it lands. **Day D is final at D+2 07:00 UTC** (30 h tail + 1 h margin). Until then the daily total is labelled provisional. Details in ADR-003.
- **File names.** The wall-clock stamp in a file name is *local* time (`datetime.now()`), while event times are UTC. On this host (UTC) they agree (file mtime − name stamp: 0.0–1.0 s). On a host in another zone they would not, so the pipeline never reads the name stamp: "landed" = file modification time; event time = `event_time`.

### 3.6 Timestamps (rank 6)
- **Formats.**

  | Format | Rows |
  |---|---:|
  | `YYYY-MM-DD HH:MM:SS` | 25,225 |
  | ISO `…T…+00:00` | 4,098 |
  | epoch **milliseconds** (13 digits) | 1,726 |
  | `DD/MM/YYYY HH:MM` | 519 |
  | invalid `2026-13-45 99:99:99` or `0000-00-00 00:00:00` | 51 |
  | `""` | 19 |
  | `not_a_date` | 19 |
- **Rule.** Parse the four formats explicitly by pattern; never let a library guess.
  - DD/MM is parsed **day first**. Today is the 17th, so a month-first parse would *fail* on every DD/MM row. On days 1–12 of any month it would *succeed with the wrong date*, a silent error that only an explicit rule prevents.
  - DD/MM has minute precision only. The time is floored to the minute, which is the start of its own 1-minute window, so window assignment is unaffected.
  - All times are UTC.
  - Invalid → quarantine `bad_timestamp` (89 rows, 2 of them purchases).

### 3.7 Purchase quantity and 3.8 purchase price (ranks 7–8)
- **Quantity.** 0 / −1 / −2 appear on **all event types at the same rate** (views 145 of 26,602 = 0.55%, carts 22 = 0.53%, purchases 8 = 0.9%). That pattern is random corruption, not returns: there is no refund event, no link to an earlier purchase, and it hits views, which can't be returned. I don't invent a returns model.
- **Price.**
  - `""`, `N/A` and `null` have no value.
  - `GHS 240.00` and `1,240.00` *look* repairable (strip the prefix or the comma), but they are fixed literals: in **0 of 90** cases does 240.00 or 1,240.00 equal the product's real price. Repairing them puts wrong prices into Finance's revenue.
- **Rule (confirmed with the requester).** Every row needs a usable id, time, type and category. **Quantity and price are needed only for purchases**, the only event that is valued (units, revenue, Finance).
  - A purchase with an unusable quantity or price → quarantine (`purchase_bad_quantity`: 8; `purchase_unpriceable`: 7).
  - A view or cart add with an unusable quantity or price still happened and still counts. The bad field is stored as NULL; the raw text is kept in `price_raw`.
- **Finance consequence.** 15 purchase rows (1.7% of purchase-like rows) can't be valued from the feed. A real order behind them would be in Finance's ledger and not in our total. The daily match is therefore stated as **our purchases + quarantined purchase rows = Finance**, and the quarantine table lists each one with its file and line so it can be chased.

### 3.9 File structure (rank 9)
- **Headerless files.** 9 of 400 (2.25%), detected by the first line not starting with `event_id,`. Header lines are dropped by content, never by position.
- **13th column `ab_variant`.** 6 files, 477 rows. Accept 12 or 13 fields; keep `ab_variant` as an extra column.
  - A row in a 13-column file truncated to exactly 12 fields is indistinguishable from a valid row and loses only `ab_variant`, which no metric uses. Accepted.
- **Truncated rows.** 79 (0.25%) with 4–11 fields. Quarantine `truncated_row`.
- **Quoting.** `"Accra, Greater Accra"` is valid quoted CSV, so the split must be CSV-aware. A naive split on `,` would turn every such row into a 13-field row with a shifted column.

### 3.10–3.13 Category, product, city, session (ranks 10–13)
- **Category.** `phones & accessories` 37, `Phones and accessories` 33, `fashion` 32, `Groceries ` (trailing space) 29, `PHONES AND ACCESSORIES` 26. Rule: lower-case, trim, `&` → `and`, collapse spaces, then match the 4 canonical names. No unrecoverable category was seen; it would go to quarantine `unknown_category`.
- **Product.**
  - Blank id: 126 rows. Id 50000–59999: 97 rows.
  - Both still carry a valid category and, when priced, a real catalogue price, so the event happened.
  - **Views (and carts/purchases) of unknown products still count** in category totals. They're flagged `product_known = false` so a product report can exclude them.
- **City.** The `, Greater Accra` suffix is appended to *any* city (even `Lagos, Greater Accra`: 8 rows), so it is junk, not a region. Rule: keep the text before the first comma.
- **Session.** 127 blank → NULL. The row counts; funnel analysis can't place it.

## 4. Things that look wrong but are valid (confirmed in the data)

| Looks wrong | Evidence | Why it's valid |
|---|---|---|
| Blank `customer_id` | 13,387 rows (42.3%) | Guest checkout: the generator gives 42% of new sessions no account (`customer_id` only when `random() < 0.58`). Dropping them would remove 42% of all activity |
| City `Lagos` | 3,198 rows (10.1%), about the same share as each Ghanaian city | Real cross-border shoppers (Nigeria). Keep |
| Pesewa prices | 355/355 equal the GHS price × 100 | A different unit, not an error. Convert (3.2) |
| Views always quantity 1 | 26,457 of 26,602 views = 1. The other 145 are the 0.55% quantity corruption that hits every type equally | A view is one look. Quantity is meaningful only for carts/purchases |
| Sequence gaps / repeated numbers | No gaps in 2..401. The replay continues at 402..601 with old content | Sequence is a file counter, not an event key. The first file is `000002` because the counter increments before writing. Dedup is by `event_id`, never by file or sequence |
| Lateness of −0.1 ms on 3 rows | All epoch-ms, within 1 ms of file mtime | Clock and filesystem timestamp resolution |

## 5. A simulator trap: same cohort, same event ids

The cohort name is the generator's only random seed:
- Two normal runs of `cohort_1` emit **the identical `event_id` sequence** with different timestamps (263/263 ids in a 3-batch test).
- The `cohort_1` normal and flash-sale runs, which diverge from the first batch, still share **2,073 ids (about 11%)**, each with a different payload.

Global dedup on `event_id` would therefore silently drop most of a *second* generator run fed into the same database, and the scoreboard would look frozen. Production ids are unique, so this is a simulator artifact, not a feed defect. It decides how I test: **every generator run used for a measurement (load-test steps, latency runs, drill rehearsals) starts from a clean database and checkpoint**, and the runbook warns that restarting the generator into a live pipeline re-sends old ids.

## 6. Replay and quarantine

A replayed file repeats its malformed lines under a new file name, so the quarantine table (keyed on file + line) gains new rows: 89 in this replay. They are kept on purpose (every physical line is accounted for). `quarantine.line_md5` lets reports count **distinct** bad lines, so a quarantine report doesn't double-count either.
