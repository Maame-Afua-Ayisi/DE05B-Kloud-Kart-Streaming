baseline (correct): 867 purchases, GHS 1,895,954.49
| defect if unhandled | purchase rows | GHS effect on revenue | % of revenue |
|---|---:|---:|---:|
| pesewa price read as cedis (x100) | 11 | +3,229,028.55 | +170.31% |
| duplicates: replayed file (identical row, new file name) | 435 | +918,369.88 | +48.44% |
| event type spelled 'Purchase' (missed by exact match) | 137 | -352,582.19 | -18.60% |
| event type spelled 'PURCHASE' (missed by exact match) | 152 | -314,790.18 | -16.60% |
| event type spelled 'checkout' (missed by exact match) | 124 | -213,902.60 | -11.28% |
| quarantined purchase: purchase_bad_quantity | 14 | -54,134.76 | -2.86% |
| duplicates: exact copy in same file | 9 | +7,418.07 | +0.39% |
|   of which literal 240/1,240 'repaired' -> wrong revenue | 1 | -5,146.81 | -0.27% |
| duplicates: re-sent old event_id | 1 | +2,702.68 | +0.14% |
| late event: event day != landing day | 1 | +2,458.68 | +0.13% |
| quarantined purchase: purchase_unpriceable | 10 | +0.00 | +0.00% |
| DD/MM timestamp (month-first parse swaps/fails) | 11 | +0.00 | +0.00% |
| quarantined purchase: bad_timestamp | 3 | +0.00 | +0.00% |
| category spelling (split into a 5th+ category) | 3 | +0.00 | +0.00% |

negative lateness rows: [('events_000167_20261217T105636.csv', 5, '1797504996795', '2026-12-17T10:56:36.794912'), ('events_000283_20261217T110225.csv', 14, '1797505345609', '2026-12-17T11:02:25.608918'), ('events_000394_20261217T110759.csv', 74, '1797505679397', '2026-12-17T11:07:59.396891')]
