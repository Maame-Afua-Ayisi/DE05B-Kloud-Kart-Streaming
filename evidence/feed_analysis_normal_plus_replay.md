# Feed analysis: landing_explore\normal

Generated 2026-12-17T11:10:10Z by `python tools/analyse_feed.py landing_explore/normal --truth landing_explore/truth_normal.json --out docs/evidence/feed_analysis_normal_plus_replay.md --json docs/evidence/feed_analysis_normal_plus_replay.json`

## File structure

| item | count |
|---|---|
| files | 600 |
| files with no header row | 11 (1.83%) |
| files with 13th column `ab_variant` | 10 (1.67%) |
| sequence range | 2..601 |
| sequence gaps | [] |
| file mtime minus file-name stamp (s): min / median / max | 0.0 / 0.5 / 1.0 |


Headerless files: ['events_000033_20261217T104953.csv', 'events_000034_20261217T104956.csv', 'events_000062_20261217T105120.csv', 'events_000091_20261217T105248.csv', 'events_000115_20261217T105400.csv', 'events_000178_20261217T105709.csv', 'events_000189_20261217T105742.csv', 'events_000336_20261217T110504.csv', 'events_000377_20261217T110708.csv', 'events_000536_20261217T110921.csv', 'events_000577_20261217T110939.csv']


13-column files: ['events_000098_20261217T105309.csv', 'events_000166_20261217T105633.csv', 'events_000339_20261217T110513.csv', 'events_000353_20261217T110556.csv', 'events_000362_20261217T110623.csv', 'events_000399_20261217T110814.csv', 'events_000539_20261217T110923.csv', 'events_000553_20261217T110929.csv', 'events_000562_20261217T110932.csv', 'events_000599_20261217T110948.csv']


## Reconciliation, every physical line

| line class | rows | % of data rows |
|---|---:|---:|
| **physical lines** | 48264 | |
| header lines | 589 | |
| blank lines | 0 | |
| **data rows** | 47675 | 100.00% |
| valid unique | 31145 | 65.33% |
| duplicate: identical row, other file (replay) | 15879 | 33.31% |
| duplicate: exact copy, same file | 228 | 0.48% |
| duplicate: re-sent old event_id, other payload | 151 | 0.32% |
| quarantined: bad_timestamp | 130 | 0.27% |
| quarantined: truncated_row | 118 | 0.25% |
| quarantined: purchase_bad_quantity | 14 | 0.03% |
| quarantined: purchase_unpriceable | 10 | 0.02% |
| **sum of buckets** | 47675 | OK = data rows |

Check: physical 48264 = header 589 + blank 0 + data 47675 -> OK

Re-sent ids whose first occurrence was quarantined (pipeline inserts the re-send as a new event): **0**

Generator manifest cross-check: 0 file(s) disagree on data-row count/header []


## Independent defect counts (a row can have several)

| defect | rows | % of data rows |
|---|---:|---:|
| event_type non-canonical spelling | 23452 | 49.19% |
| blank customer_id (guest) | 20042 | 42.04% |
| city Lagos (cross-border) | 4781 | 10.03% |
| 13th column ab_variant | 806 | 1.69% |
| price in pesewas (GHp) | 540 | 1.13% |
| price unparseable | 292 | 0.61% |
| quantity <= 0 | 268 | 0.56% |
| category not canonical (case/space/&) | 242 | 0.51% |
| blank product_id | 190 | 0.40% |
| blank session_id | 184 | 0.39% |
| product_id outside catalogue | 143 | 0.30% |
| invalid timestamp | 130 | 0.27% |
| truncated row (<12 fields) | 118 | 0.25% |
| city with region suffix | 110 | 0.23% |

### event_type_raw

| value | rows |
|---|---:|
| `view` | 19790 |
| `product_view` | 6786 |
| `View` | 6754 |
| `PAGE_VIEW` | 6724 |
| `add_to_cart` | 3675 |
| `cart_add` | 1329 |
| `AddToCart` | 1230 |
| `purchase` | 710 |
| `PURCHASE` | 220 |
| `Purchase` | 210 |
| `checkout` | 199 |

### ts_format

| value | rows |
|---|---:|
| `YYYY-MM-DD HH:MM:SS` | 37984 |
| `ISO +00:00` | 6169 |
| `epoch ms` | 2609 |
| `DD/MM/YYYY HH:MM` | 783 |
| `YYYY-MM-DD HH:MM:SS (invalid value)` | 74 |
| `unparseable: ''` | 29 |
| `unparseable: 'not_a_date'` | 27 |

### price_kind

| value | rows |
|---|---:|
| `GHS n.nn` | 46748 |
| `GHp integer pesewas` | 540 |
| `unparseable: 'GHS 240.00' (currency 'GHS')` | 71 |
| `unparseable: '' (currency 'GHS')` | 64 |
| `unparseable: '1,240.00' (currency 'GHS')` | 56 |
| `unparseable: 'null' (currency 'GHS')` | 50 |
| `unparseable: 'N/A' (currency 'GHS')` | 47 |
| `unparseable: 'GHS 240.00' (currency 'GHp')` | 3 |
| `unparseable: 'null' (currency 'GHp')` | 1 |

### category_raw

| value | rows |
|---|---:|
| `Phones and Accessories` | 14358 |
| `Groceries` | 11151 |
| `Appliances` | 11116 |
| `Fashion` | 10772 |
| `phones & accessories` | 57 |
| `Phones and accessories` | 53 |
| `Groceries ` | 49 |
| `fashion` | 44 |
| `PHONES AND ACCESSORIES` | 39 |

### city_raw

| value | rows |
|---|---:|
| `Accra` | 9542 |
| `Cape Coast` | 4894 |
| `Ho` | 4888 |
| `Kumasi` | 4818 |
| `Lagos` | 4781 |
| `Tema` | 4710 |
| `Sunyani` | 4649 |
| `Tamale` | 4583 |
| `Takoradi` | 4582 |
| `Accra, Greater Accra` | 21 |
| `Tema, Greater Accra` | 18 |
| `Takoradi, Greater Accra` | 15 |
| `Lagos, Greater Accra` | 12 |
| `Cape Coast, Greater Accra` | 12 |
| `Ho, Greater Accra` | 9 |
| `Tamale, Greater Accra` | 9 |
| `Sunyani, Greater Accra` | 7 |
| `Kumasi, Greater Accra` | 7 |

### fields

| value | rows |
|---|---:|
| `12` | 46751 |
| `13` | 806 |
| `4` | 21 |
| `8` | 19 |
| `7` | 16 |
| `5` | 15 |
| `10` | 15 |
| `9` | 12 |
| `6` | 12 |
| `11` | 8 |

### device

| value | rows |
|---|---:|
| `android` | 23984 |
| `desktop` | 7914 |
| `ios` | 7875 |
| `mobile_web` | 7792 |

### quantity by normalised event type

| type | quantity | rows |
|---|---|---:|
| add_to_cart | -1 | 9 |
| add_to_cart | -2 | 13 |
| add_to_cart | 0 | 11 |
| add_to_cart | 1 | 4549 |
| add_to_cart | 2 | 1074 |
| add_to_cart | 3 | 448 |
| add_to_cart | 5 | 130 |
| purchase | -1 | 5 |
| purchase | -2 | 7 |
| purchase | 0 | 2 |
| purchase | 1 | 984 |
| purchase | 2 | 211 |
| purchase | 3 | 107 |
| purchase | 5 | 23 |
| view | -1 | 86 |
| view | -2 | 73 |
| view | 0 | 62 |
| view | 1 | 39817 |

## Prices

- Products with a single GHS price across all valid rows: 26/26 (each product has one fixed price, so the price can be checked)
- GHp rows whose value/100 equals the product's GHS price: 355/355
- 'GHS 240.00' / '1,240.00' literal rows whose stripped value equals the product's real price: 0/130
- literal-price rows (product_id, raw, true price): [(9026, '1,240.00', 193.45), (9018, '1,240.00', 466.18), (9025, 'GHS 240.00', 300.94), (9005, '1,240.00', 2215.37), (9025, '1,240.00', 300.94), (9002, 'GHS 240.00', 176.73), (9005, '1,240.00', 2215.37), (9005, '1,240.00', 2215.37), (9004, 'GHS 240.00', 1221.25), (9024, 'GHS 240.00', 254.35), (9024, '1,240.00', 254.35), (9019, 'GHS 240.00', 299.11)]
- unparseable price rows by (raw value, event type): {('1,240.00', 'view'): 52, ('N/A', 'view'): 43, ('GHS 240.00', 'view'): 58, ('null', 'view'): 44, ('null', 'purchase'): 5, ('1,240.00', 'add_to_cart'): 4, ('', 'view'): 56, ('N/A', 'add_to_cart'): 4, ('', 'add_to_cart'): 4, ('null', 'add_to_cart'): 2, ('GHS 240.00', 'add_to_cart'): 15, ('GHS 240.00', 'purchase'): 1, ('', 'purchase'): 4}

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

