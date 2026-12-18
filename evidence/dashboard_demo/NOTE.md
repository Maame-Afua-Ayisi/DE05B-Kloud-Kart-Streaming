# Dashboard demo, 2026-12-18 (UTC)

Machine: see [docs/machine.md](../../docs/machine.md). Spark ingester `stream_v1`, freshness alert container, dashboard container (`scripts/start_dashboard.sh`), feed `event_generator.py --cohort cohort_1 --minutes 6` from a reset database.

| Time (UTC) | What happened | Screenshot / record |
|---|---|---|
| 11:36:3x | Pipeline up (`python run_all.py up`), feed started | - |
| 11:37:35 | Dark mode, first version with a 60-minute window (later narrowed to 30 min) | `0_fresh_dark_60min_window.png` |
| 11:38:24 | Fresh: 8 s behind, 2 files waiting | `1_fresh_light.png` |
| 11:38:36 | Spark ingester stopped on purpose (`scripts/stop_spark_ingester.sh`), feed kept running | - |
| 11:39:24 | FIRING email: "shopper numbers stale (48.7 s > 30 s)" | Mailpit inbox |
| 11:39:56 | Dashboard: 81 s behind, red "Stale", 27 files waiting, FIRING listed | `2_stale_job_stopped.png` |
| 11:40:12 | Ingester restarted (`scripts/start_spark_ingester.sh v1`) | - |
| 11:41:06 | Caught up: 7 s behind; the backlog shows as red dots up to about 110 s on the delay chart | `3_caught_up.png` |
| 11:41:09 | RESOLVED email: "shopper numbers fresh again" | Mailpit inbox |

**Feed line added later the same day** (flowing / idle, under the headline; idle after `FEED_IDLE_S`, default 60 s without a new file):

| Time (UTC) | State | Screenshot |
|---|---|---|
| 12:05:22 | Job and feed both stopped since 11:54: Stale 661 s, 17 files waiting, "Feed idle: no new file for 10 min" | `4_feed_idle_job_stopped.png` |
| 12:06:46 | Pipeline restarted + 1-minute feed run: Stale 737 s while the 17 old files load, "Feed flowing, last file 1 s ago" | `5_feed_flowing_catching_up.png` |
| 12:08:29 | Feed finished at 12:07:05: Fresh 0 s, "Feed idle: no new file for 83 s, so the totals are not moving" | `6_feed_idle_fresh.png` |

The totals did not grow during the 1-minute run: its events repeat the start of the earlier run (data_findings F-14).

The dashboard only reads: a read-only database session, the landing folder mounted read-only, and Mailpit's message list. Reconcile result for this run: [reconcile.txt](reconcile.txt).
