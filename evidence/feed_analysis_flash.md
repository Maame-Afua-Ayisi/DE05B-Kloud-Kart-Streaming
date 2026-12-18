# Feed analysis: landing_explore\flash

Generated 2026-12-17T10:53:41Z by `python tools/analyse_feed.py landing_explore/flash --truth landing_explore/truth_flash.json --out docs/evidence/feed_analysis_flash.md --json docs/evidence/feed_analysis_flash.json`

## File structure

| item | count |
|---|---|
| files | 100 |
| files with no header row | 2 (2.00%) |
| files with 13th column `ab_variant` | 3 (3.00%) |
| sequence range | 2..101 |
| sequence gaps | [] |
| file mtime minus file-name stamp (s): min / median / max | 0.0 / 0.5 / 1.0 |


Headerless files: ['events_000008_20261217T104838.csv', 'events_000027_20261217T104935.csv']


13-column files: ['events_000012_20261217T104850.csv', 'events_000032_20261217T104950.csv', 'events_000080_20261217T105215.csv']


## Reconciliation, every physical line

| line class | rows | % of data rows |
|---|---:|---:|
| **physical lines** | 18540 | |
| header lines | 98 | |
| blank lines | 0 | |
| **data rows** | 18442 | 100.00% |
| valid unique | 18263 | 99.03% |
| quarantined: bad_timestamp | 52 | 0.28% |
| duplicate: exact copy, same file | 51 | 0.28% |
| quarantined: truncated_row | 44 | 0.24% |
| duplicate: re-sent old event_id, other payload | 23 | 0.12% |
| quarantined: purchase_bad_quantity | 7 | 0.04% |
| quarantined: purchase_unpriceable | 2 | 0.01% |
| **sum of buckets** | 18442 | OK = data rows |

Check: physical 18540 = header 98 + blank 0 + data 18442 -> OK

Re-sent ids whose first occurrence was quarantined (pipeline inserts the re-send as a new event): **0**

Generator manifest cross-check: 0 file(s) disagree on data-row count/header []


## Independent defect counts (a row can have several)

| defect | rows | % of data rows |
|---|---:|---:|
| event_type non-canonical spelling | 8930 | 48.42% |
| blank customer_id (guest) | 7599 | 41.20% |
| city Lagos (cross-border) | 1897 | 10.29% |
| 13th column ab_variant | 596 | 3.23% |
| price in pesewas (GHp) | 186 | 1.01% |
| price unparseable | 114 | 0.62% |
| quantity <= 0 | 94 | 0.51% |
| blank product_id | 90 | 0.49% |
| category not canonical (case/space/&) | 86 | 0.47% |
| blank session_id | 82 | 0.44% |
| product_id outside catalogue | 52 | 0.28% |
| invalid timestamp | 52 | 0.28% |
| truncated row (<12 fields) | 44 | 0.24% |
| city with region suffix | 33 | 0.18% |

### event_type_raw

| value | rows |
|---|---:|
| `view` | 7744 |
| `product_view` | 2639 |
| `PAGE_VIEW` | 2557 |
| `View` | 2501 |
| `add_to_cart` | 1464 |
| `AddToCart` | 503 |
| `cart_add` | 463 |
| `purchase` | 288 |
| `checkout` | 96 |
| `PURCHASE` | 88 |
| `Purchase` | 83 |

### ts_format

| value | rows |
|---|---:|
| `YYYY-MM-DD HH:MM:SS` | 14750 |
| `ISO +00:00` | 2383 |
| `epoch ms` | 981 |
| `DD/MM/YYYY HH:MM` | 276 |
| `YYYY-MM-DD HH:MM:SS (invalid value)` | 26 |
| `unparseable: 'not_a_date'` | 14 |
| `unparseable: ''` | 12 |

### price_kind

| value | rows |
|---|---:|
| `GHS n.nn` | 18108 |
| `GHp integer pesewas` | 186 |
| `unparseable: 'GHS 240.00' (currency 'GHS')` | 30 |
| `unparseable: 'N/A' (currency 'GHS')` | 26 |
| `unparseable: '' (currency 'GHS')` | 24 |
| `unparseable: '1,240.00' (currency 'GHS')` | 19 |
| `unparseable: 'null' (currency 'GHS')` | 15 |

### category_raw

| value | rows |
|---|---:|
| `Phones and Accessories` | 5856 |
| `Groceries` | 4262 |
| `Appliances` | 4120 |
| `Fashion` | 4109 |
| `Phones and accessories` | 26 |
| `fashion` | 18 |
| `phones & accessories` | 14 |
| `Groceries ` | 14 |
| `PHONES AND ACCESSORIES` | 14 |

### city_raw

| value | rows |
|---|---:|
| `Accra` | 3610 |
| `Takoradi` | 1909 |
| `Lagos` | 1897 |
| `Kumasi` | 1892 |
| `Sunyani` | 1875 |
| `Tema` | 1839 |
| `Ho` | 1806 |
| `Tamale` | 1790 |
| `Cape Coast` | 1747 |
| `Accra, Greater Accra` | 8 |
| `Lagos, Greater Accra` | 7 |
| `Takoradi, Greater Accra` | 6 |
| `Cape Coast, Greater Accra` | 3 |
| `Ho, Greater Accra` | 3 |
| `Tema, Greater Accra` | 2 |
| `Tamale, Greater Accra` | 2 |
| `Kumasi, Greater Accra` | 1 |
| `Sunyani, Greater Accra` | 1 |

### fields

| value | rows |
|---|---:|
| `12` | 17802 |
| `13` | 596 |
| `11` | 8 |
| `6` | 7 |
| `9` | 7 |
| `4` | 6 |
| `8` | 6 |
| `7` | 5 |
| `5` | 3 |
| `10` | 2 |

### device

| value | rows |
|---|---:|
| `android` | 9181 |
| `mobile_web` | 3112 |
| `ios` | 3062 |
| `desktop` | 3051 |

### quantity by normalised event type

| type | quantity | rows |
|---|---|---:|
| add_to_cart | -1 | 3 |
| add_to_cart | -2 | 5 |
| add_to_cart | 0 | 7 |
| add_to_cart | 1 | 1834 |
| add_to_cart | 2 | 376 |
| add_to_cart | 3 | 151 |
| add_to_cart | 5 | 52 |
| purchase | -1 | 1 |
| purchase | -2 | 3 |
| purchase | 0 | 3 |
| purchase | 1 | 412 |
| purchase | 2 | 89 |
| purchase | 3 | 39 |
| purchase | 5 | 8 |
| view | -1 | 18 |
| view | -2 | 29 |
| view | 0 | 25 |
| view | 1 | 15366 |

## Prices

- Products with a single GHS price across all valid rows: 26/26 (each product has one fixed price, so the price can be checked)
- GHp rows whose value/100 equals the product's GHS price: 183/183
- 'GHS 240.00' / '1,240.00' literal rows whose stripped value equals the product's real price: 0/49
- literal-price rows (product_id, raw, true price): [(9020, '1,240.00', 171.18), (9007, 'GHS 240.00', 1033.5), (9012, 'GHS 240.00', 5647.11), (9026, '1,240.00', 193.45), (9016, '1,240.00', 293.61), (9016, 'GHS 240.00', 293.61), (9014, 'GHS 240.00', 2435.47), (9022, '1,240.00', 42.09), (9012, 'GHS 240.00', 5647.11), (9019, '1,240.00', 299.11), (9023, 'GHS 240.00', 283.55), (9017, 'GHS 240.00', 274.83)]
- unparseable price rows by (raw value, event type): {('1,240.00', 'view'): 15, ('GHS 240.00', 'view'): 26, ('GHS 240.00', 'add_to_cart'): 3, ('N/A', 'add_to_cart'): 5, ('null', 'view'): 15, ('N/A', 'view'): 21, ('', 'view'): 22, ('GHS 240.00', 'purchase'): 1, ('1,240.00', 'purchase'): 1, ('1,240.00', 'add_to_cart'): 3, ('', 'add_to_cart'): 2}

## Event types

| spelling | same-session add_to_cart of same product | rows |
|---|---|---:|
| `PURCHASE` | cart of same product in session | 84 |
| `PURCHASE` | no cart seen | 3 |
| `Purchase` | cart of same product in session | 75 |
| `Purchase` | no cart seen | 5 |
| `checkout` | cart of same product in session | 93 |
| `checkout` | no cart seen | 3 |
| `purchase` | cart of same product in session | 274 |
| `purchase` | no cart seen | 6 |

## Late data (valid unique rows; lateness = file mtime minus event_time)

| bucket | rows | % |
|---|---:|---:|
| < 0 s (event after landing; clock skew) | 0 | 0.00% |
| 0-30 s | 17422 | 95.40% |
| 30 s - 2 min | 177 | 0.97% |
| 2-25 min | 595 | 3.26% |
| 25 min - 2 h | 0 | 0.00% |
| 2-31 h | 69 | 0.38% |
| >= 31 h | 0 | 0.00% |

max lateness 30.00 h; p50 13.8 s; event date != landing date (crosses midnight UTC): 52 rows (0.28%)

DD/MM rows with day <= 12 (a month-first parse gives a valid but wrong date): 0. On days 13-31 a month-first parse fails outright (month > 12); on days 1-12 of every month it silently swaps day and month.

