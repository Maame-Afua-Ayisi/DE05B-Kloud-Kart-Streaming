# Schema inspection (raw text, column by column)

Produced by `python tools/inspect_schema.py landing_explore/normal_only landing_explore/flash`. Raw values only: no cleaning rules, no type conversion, not `jobs/core/parsing.py`. Shapes: digit → 9, lower-case letter → a, upper-case → A, runs counted.

## normal_only

Folders: `landing_explore/normal_only`

| Measure | Count |
|---|---:|
| files | 400 |
| files with header | 391 |
| files without header | 9 |
| header with extra column | 6 |
| header lines | 391 |
| blank lines | 0 |
| data rows | 31,657 |

Fields per data row (12 expected):

| Fields | Rows |
|---:|---:|
| 4 | 12 |
| 5 | 12 |
| 6 | 8 |
| 7 | 11 |
| 8 | 12 |
| 9 | 9 |
| 10 | 9 |
| 11 | 6 |
| 12 | 31,101 |
| 13 | 477 |

### Columns

#### `event_id` → event_id text PRIMARY KEY

- present in 31,657 of 31,657 data rows; blank 0 (0.00% of present); 31,324 distinct non-blank values
- named formats: e- + 13 hex: 31,657

#### `event_time` → event_time timestamptz NOT NULL (+ event_date)

- present in 31,657 of 31,657 data rows; blank 19 (0.06% of present); 4,564 distinct non-blank values
- named formats: YYYY-MM-DD HH:MM:SS: 25,276; ISO YYYY-MM-DDTHH:MM:SS+00:00: 4,098; epoch, 13 digits (ms): 1,726; DD/MM/YYYY HH:MM: 519
- **outside the named formats: 19 rows**, shapes `a{3}_a_a{4}` ×19; examples `not_a_date` ×19

#### `session_id` → session_id text

- present in 31,657 of 31,657 data rows; blank 127 (0.40% of present); 12,009 distinct non-blank values
- named formats: s- + 10 hex: 31,530

#### `customer_id` → customer_id text (NULL = guest)

- present in 31,657 of 31,657 data rows; blank 13,387 (42.29% of present); 6,664 distinct non-blank values
- named formats: c- + 6 digits: 18,270

#### `product_id` → product_id integer + product_known boolean

- present in 31,645 of 31,657 data rows; blank 126 (0.40% of present); 121 distinct non-blank values
- named formats: integer: 31,519
- numeric range of the parseable values: 9001 to 59891
- inside the 9001-9026 catalogue: 31,422; outside: 97

#### `category` → category text NOT NULL

- present in 31,633 of 31,657 data rows; blank 0 (0.00% of present); 9 distinct non-blank values
- 29 values with leading/trailing spaces
- every value: `Phones and Accessories` ×9,577, `Groceries` ×7,376, `Appliances` ×7,353, `Fashion` ×7,170, `phones & accessories` ×37, `Phones and accessories` ×33, `fashion` ×32, `Groceries ` ×29, `PHONES AND ACCESSORIES` ×26

#### `event_type` → event_type text, one of view/add_to_cart/purchase

- present in 31,625 of 31,657 data rows; blank 0 (0.00% of present); 11 distinct non-blank values
- every value: `view` ×13,165, `product_view` ×4,506, `View` ×4,488, `PAGE_VIEW` ×4,454, `add_to_cart` ×2,431, `cart_add` ×881, `AddToCart` ×806, `purchase` ×468, `PURCHASE` ×154, `Purchase` ×141, `checkout` ×131

#### `quantity` → quantity integer > 0

- present in 31,614 of 31,657 data rows; blank 0 (0.00% of present); 7 distinct non-blank values
- named formats: integer: 31,614
- numeric range of the parseable values: -2 to 5
- values: `-2` ×61, `-1` ×63, `0` ×51, `1` ×30,127, `2` ×844, `3` ×363, `5` ×105

#### `unit_price` → unit_price_ghs numeric(12,2) + price_raw text

- present in 31,602 of 31,657 data rows; blank 41 (0.13% of present); 56 distinct non-blank values
- named formats: decimal, 2 places: 31,040; integer: 362
- **outside the named formats: 159 rows**, shapes `A{3} 9{3}.9{2}` ×49, `9,9{3}.9{2}` ×41, `a{4}` ×35, `A/A` ×34; examples `GHS 240.00` ×49, `1,240.00` ×41, `null` ×35, `N/A` ×34
- numeric range of the parseable values: 42.09 to 608335

#### `currency` → currency_raw text

- present in 31,593 of 31,657 data rows; blank 0 (0.00% of present); 2 distinct non-blank values
- every value: `GHS` ×31,228, `GHp` ×365

#### `device` → device text

- present in 31,584 of 31,657 data rows; blank 0 (0.00% of present); 4 distinct non-blank values
- every value: `android` ×15,948, `desktop` ×5,261, `mobile_web` ×5,226, `ios` ×5,149

#### `city` → city text

- present in 31,578 of 31,657 data rows; blank 0 (0.00% of present); 18 distinct non-blank values
- every value: `Accra` ×6,271, `Cape Coast` ×3,283, `Ho` ×3,212, `Lagos` ×3,198, `Tema` ×3,179, `Kumasi` ×3,177, `Sunyani` ×3,079, `Takoradi` ×3,065, `Tamale` ×3,042, `Accra, Greater Accra` ×13, `Tema, Greater Accra` ×12, `Takoradi, Greater Accra` ×10, `Lagos, Greater Accra` ×8, `Ho, Greater Accra` ×7, `Cape Coast, Greater Accra` ×7, `Sunyani, Greater Accra` ×5, `Kumasi, Greater Accra` ×5, `Tamale, Greater Accra` ×5

#### `ab_variant` → ab_variant text

- present in 477 of 31,657 data rows; blank 158 (33.12% of present); 2 distinct non-blank values
- every value: `A` ×167, `B` ×152

## flash

Folders: `landing_explore/flash`

| Measure | Count |
|---|---:|
| files | 100 |
| files with header | 98 |
| files without header | 2 |
| header with extra column | 3 |
| header lines | 98 |
| blank lines | 0 |
| data rows | 18,442 |

Fields per data row (12 expected):

| Fields | Rows |
|---:|---:|
| 4 | 6 |
| 5 | 3 |
| 6 | 7 |
| 7 | 5 |
| 8 | 6 |
| 9 | 7 |
| 10 | 2 |
| 11 | 8 |
| 12 | 17,802 |
| 13 | 596 |

### Columns

#### `event_id` → event_id text PRIMARY KEY

- present in 18,442 of 18,442 data rows; blank 0 (0.00% of present); 18,368 distinct non-blank values
- named formats: e- + 13 hex: 18,442

#### `event_time` → event_time timestamptz NOT NULL (+ event_date)

- present in 18,442 of 18,442 data rows; blank 12 (0.07% of present); 1,949 distinct non-blank values
- named formats: YYYY-MM-DD HH:MM:SS: 14,776; ISO YYYY-MM-DDTHH:MM:SS+00:00: 2,383; epoch, 13 digits (ms): 981; DD/MM/YYYY HH:MM: 276
- **outside the named formats: 14 rows**, shapes `a{3}_a_a{4}` ×14; examples `not_a_date` ×14

#### `session_id` → session_id text

- present in 18,442 of 18,442 data rows; blank 82 (0.44% of present); 6,955 distinct non-blank values
- named formats: s- + 10 hex: 18,360

#### `customer_id` → customer_id text (NULL = guest)

- present in 18,442 of 18,442 data rows; blank 7,599 (41.20% of present); 3,995 distinct non-blank values
- named formats: c- + 6 digits: 10,843

#### `product_id` → product_id integer + product_known boolean

- present in 18,436 of 18,442 data rows; blank 90 (0.49% of present); 78 distinct non-blank values
- named formats: integer: 18,346
- numeric range of the parseable values: 9001 to 59940
- inside the 9001-9026 catalogue: 18,294; outside: 52

#### `category` → category text NOT NULL

- present in 18,433 of 18,442 data rows; blank 0 (0.00% of present); 9 distinct non-blank values
- 14 values with leading/trailing spaces
- every value: `Phones and Accessories` ×5,856, `Groceries` ×4,262, `Appliances` ×4,120, `Fashion` ×4,109, `Phones and accessories` ×26, `fashion` ×18, `phones & accessories` ×14, `Groceries ` ×14, `PHONES AND ACCESSORIES` ×14

#### `event_type` → event_type text, one of view/add_to_cart/purchase

- present in 18,426 of 18,442 data rows; blank 0 (0.00% of present); 11 distinct non-blank values
- every value: `view` ×7,744, `product_view` ×2,639, `PAGE_VIEW` ×2,557, `View` ×2,501, `add_to_cart` ×1,464, `AddToCart` ×503, `cart_add` ×463, `purchase` ×288, `checkout` ×96, `PURCHASE` ×88, `Purchase` ×83

#### `quantity` → quantity integer > 0

- present in 18,421 of 18,442 data rows; blank 0 (0.00% of present); 7 distinct non-blank values
- named formats: integer: 18,421
- numeric range of the parseable values: -2 to 5
- values: `-2` ×37, `-1` ×22, `0` ×35, `1` ×17,612, `2` ×465, `3` ×190, `5` ×60

#### `unit_price` → unit_price_ghs numeric(12,2) + price_raw text

- present in 18,415 of 18,442 data rows; blank 24 (0.13% of present); 56 distinct non-blank values
- named formats: decimal, 2 places: 18,115; integer: 186
- **outside the named formats: 90 rows**, shapes `A{3} 9{3}.9{2}` ×30, `A/A` ×26, `9,9{3}.9{2}` ×19, `a{4}` ×15; examples `GHS 240.00` ×30, `N/A` ×26, `1,240.00` ×19, `null` ×15
- numeric range of the parseable values: 42.09 to 608335

#### `currency` → currency_raw text

- present in 18,408 of 18,442 data rows; blank 0 (0.00% of present); 2 distinct non-blank values
- every value: `GHS` ×18,222, `GHp` ×186

#### `device` → device text

- present in 18,406 of 18,442 data rows; blank 0 (0.00% of present); 4 distinct non-blank values
- every value: `android` ×9,181, `mobile_web` ×3,112, `ios` ×3,062, `desktop` ×3,051

#### `city` → city text

- present in 18,398 of 18,442 data rows; blank 0 (0.00% of present); 18 distinct non-blank values
- every value: `Accra` ×3,610, `Takoradi` ×1,909, `Lagos` ×1,897, `Kumasi` ×1,892, `Sunyani` ×1,875, `Tema` ×1,839, `Ho` ×1,806, `Tamale` ×1,790, `Cape Coast` ×1,747, `Accra, Greater Accra` ×8, `Lagos, Greater Accra` ×7, `Takoradi, Greater Accra` ×6, `Cape Coast, Greater Accra` ×3, `Ho, Greater Accra` ×3, `Tema, Greater Accra` ×2, `Tamale, Greater Accra` ×2, `Kumasi, Greater Accra` ×1, `Sunyani, Greater Accra` ×1

#### `ab_variant` → ab_variant text

- present in 596 of 18,442 data rows; blank 193 (32.38% of present); 2 distinct non-blank values
- every value: `B` ×202, `A` ×201

