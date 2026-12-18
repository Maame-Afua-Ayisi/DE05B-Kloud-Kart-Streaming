# Feed analysis: landing_explore\normal_only

Generated 2026-12-17T11:10:04Z by `python tools/analyse_feed.py landing_explore/normal_only --truth landing_explore/truth_normal.json --out docs/evidence/feed_analysis_normal.md --json docs/evidence/feed_analysis_normal.json`

## File structure

| item | count |
|---|---|
| files | 400 |
| files with no header row | 9 (2.25%) |
| files with 13th column `ab_variant` | 6 (1.50%) |
| sequence range | 2..401 |
| sequence gaps | [] |
| file mtime minus file-name stamp (s): min / median / max | 0.0 / 0.5 / 1.0 |


Headerless files: ['events_000033_20261217T104953.csv', 'events_000034_20261217T104956.csv', 'events_000062_20261217T105120.csv', 'events_000091_20261217T105248.csv', 'events_000115_20261217T105400.csv', 'events_000178_20261217T105709.csv', 'events_000189_20261217T105742.csv', 'events_000336_20261217T110504.csv', 'events_000377_20261217T110708.csv']


13-column files: ['events_000098_20261217T105309.csv', 'events_000166_20261217T105633.csv', 'events_000339_20261217T110513.csv', 'events_000353_20261217T110556.csv', 'events_000362_20261217T110623.csv', 'events_000399_20261217T110814.csv']


## Reconciliation, every physical line

| line class | rows | % of data rows |
|---|---:|---:|
| **physical lines** | 32048 | |
| header lines | 391 | |
| blank lines | 0 | |
| **data rows** | 31657 | 100.00% |
| valid unique | 31145 | 98.38% |
| duplicate: exact copy, same file | 228 | 0.72% |
| duplicate: re-sent old event_id, other payload | 101 | 0.32% |
| quarantined: bad_timestamp | 89 | 0.28% |
| quarantined: truncated_row | 79 | 0.25% |
| quarantined: purchase_bad_quantity | 8 | 0.03% |
| quarantined: purchase_unpriceable | 7 | 0.02% |
| **sum of buckets** | 31657 | OK = data rows |

Check: physical 32048 = header 391 + blank 0 + data 31657 -> OK

Re-sent ids whose first occurrence was quarantined (pipeline inserts the re-send as a new event): **0**

Generator manifest cross-check: 0 file(s) disagree on data-row count/header []


## Independent defect counts (a row can have several)

| defect | rows | % of data rows |
|---|---:|---:|
| event_type non-canonical spelling | 15561 | 49.16% |
| blank customer_id (guest) | 13387 | 42.29% |
| city Lagos (cross-border) | 3198 | 10.10% |
| 13th column ab_variant | 477 | 1.51% |
| price in pesewas (GHp) | 362 | 1.14% |
| price unparseable | 200 | 0.63% |
| quantity <= 0 | 175 | 0.55% |
| category not canonical (case/space/&) | 157 | 0.50% |
| blank session_id | 127 | 0.40% |
| blank product_id | 126 | 0.40% |
| product_id outside catalogue | 97 | 0.31% |
| invalid timestamp | 89 | 0.28% |
| truncated row (<12 fields) | 79 | 0.25% |
| city with region suffix | 72 | 0.23% |

### event_type_raw

| value | rows |
|---|---:|
| `view` | 13165 |
| `product_view` | 4506 |
| `View` | 4488 |
| `PAGE_VIEW` | 4454 |
| `add_to_cart` | 2431 |
| `cart_add` | 881 |
| `AddToCart` | 806 |
| `purchase` | 468 |
| `PURCHASE` | 154 |
| `Purchase` | 141 |
| `checkout` | 131 |

### ts_format

| value | rows |
|---|---:|
| `YYYY-MM-DD HH:MM:SS` | 25225 |
| `ISO +00:00` | 4098 |
| `epoch ms` | 1726 |
| `DD/MM/YYYY HH:MM` | 519 |
| `YYYY-MM-DD HH:MM:SS (invalid value)` | 51 |
| `unparseable: ''` | 19 |
| `unparseable: 'not_a_date'` | 19 |

### price_kind

| value | rows |
|---|---:|
| `GHS n.nn` | 31031 |
| `GHp integer pesewas` | 362 |
| `unparseable: 'GHS 240.00' (currency 'GHS')` | 47 |
| `unparseable: '1,240.00' (currency 'GHS')` | 41 |
| `unparseable: '' (currency 'GHS')` | 41 |
| `unparseable: 'N/A' (currency 'GHS')` | 34 |
| `unparseable: 'null' (currency 'GHS')` | 34 |
| `unparseable: 'GHS 240.00' (currency 'GHp')` | 2 |
| `unparseable: 'null' (currency 'GHp')` | 1 |

### category_raw

| value | rows |
|---|---:|
| `Phones and Accessories` | 9577 |
| `Groceries` | 7376 |
| `Appliances` | 7353 |
| `Fashion` | 7170 |
| `phones & accessories` | 37 |
| `Phones and accessories` | 33 |
| `fashion` | 32 |
| `Groceries ` | 29 |
| `PHONES AND ACCESSORIES` | 26 |

### city_raw

| value | rows |
|---|---:|
| `Accra` | 6271 |
| `Cape Coast` | 3283 |
| `Ho` | 3212 |
| `Lagos` | 3198 |
| `Tema` | 3179 |
| `Kumasi` | 3177 |
| `Sunyani` | 3079 |
| `Takoradi` | 3065 |
| `Tamale` | 3042 |
| `Accra, Greater Accra` | 13 |
| `Tema, Greater Accra` | 12 |
| `Takoradi, Greater Accra` | 10 |
| `Lagos, Greater Accra` | 8 |
| `Ho, Greater Accra` | 7 |
| `Cape Coast, Greater Accra` | 7 |
| `Sunyani, Greater Accra` | 5 |
| `Kumasi, Greater Accra` | 5 |
| `Tamale, Greater Accra` | 5 |

### fields

| value | rows |
|---|---:|
| `12` | 31101 |
| `13` | 477 |
| `5` | 12 |
| `8` | 12 |
| `4` | 12 |
| `7` | 11 |
| `9` | 9 |
| `10` | 9 |
| `6` | 8 |
| `11` | 6 |

### device

| value | rows |
|---|---:|
| `android` | 15948 |
| `desktop` | 5261 |
| `mobile_web` | 5226 |
| `ios` | 5149 |

### quantity by normalised event type

| type | quantity | rows |
|---|---|---:|
| add_to_cart | -1 | 6 |
| add_to_cart | -2 | 8 |
| add_to_cart | 0 | 8 |
| add_to_cart | 1 | 3011 |
| add_to_cart | 2 | 705 |
| add_to_cart | 3 | 293 |
| add_to_cart | 5 | 87 |
| purchase | -1 | 3 |
| purchase | -2 | 4 |
| purchase | 0 | 1 |
| purchase | 1 | 659 |
| purchase | 2 | 139 |
| purchase | 3 | 70 |
| purchase | 5 | 18 |
| view | -1 | 54 |
| view | -2 | 49 |
| view | 0 | 42 |
| view | 1 | 26457 |

## Prices

- Products with a single GHS price across all valid rows: 26/26 (each product has one fixed price, so the price can be checked)
- GHp rows whose value/100 equals the product's GHS price: 355/355
- 'GHS 240.00' / '1,240.00' literal rows whose stripped value equals the product's real price: 0/90
- literal-price rows (product_id, raw, true price): [(9026, '1,240.00', 193.45), (9018, '1,240.00', 466.18), (9025, 'GHS 240.00', 300.94), (9005, '1,240.00', 2215.37), (9025, '1,240.00', 300.94), (9002, 'GHS 240.00', 176.73), (9005, '1,240.00', 2215.37), (9005, '1,240.00', 2215.37), (9004, 'GHS 240.00', 1221.25), (9024, 'GHS 240.00', 254.35), (9024, '1,240.00', 254.35), (9019, 'GHS 240.00', 299.11)]
- unparseable price rows by (raw value, event type): {('1,240.00', 'view'): 38, ('N/A', 'view'): 31, ('GHS 240.00', 'view'): 39, ('null', 'view'): 29, ('null', 'purchase'): 4, ('1,240.00', 'add_to_cart'): 3, ('', 'view'): 36, ('N/A', 'add_to_cart'): 3, ('', 'add_to_cart'): 3, ('null', 'add_to_cart'): 2, ('GHS 240.00', 'add_to_cart'): 9, ('GHS 240.00', 'purchase'): 1, ('', 'purchase'): 2}

## Event types

| spelling | same-session add_to_cart of same product | rows |
|---|---|---:|
| `PURCHASE` | cart of same product in session | 148 |
| `PURCHASE` | no cart seen | 4 |
| `Purchase` | cart of same product in session | 136 |
| `checkout` | cart of same product in session | 121 |
| `checkout` | no cart seen | 3 |
| `purchase` | cart of same product in session | 443 |
| `purchase` | no cart seen | 11 |

## Late data (valid unique rows; lateness = file mtime minus event_time)

| bucket | rows | % |
|---|---:|---:|
| < 0 s (event after landing; clock skew) | 3 | 0.01% |
| 0-30 s | 29701 | 95.36% |
| 30 s - 2 min | 367 | 1.18% |
| 2-25 min | 946 | 3.04% |
| 25 min - 2 h | 0 | 0.00% |
| 2-31 h | 128 | 0.41% |
| >= 31 h | 0 | 0.00% |

max lateness 30.00 h; p50 13.7 s; event date != landing date (crosses midnight UTC): 86 rows (0.28%)

DD/MM rows with day <= 12 (a month-first parse gives a valid but wrong date): 0. On days 13-31 a month-first parse fails outright (month > 12); on days 1-12 of every month it silently swaps day and month.

