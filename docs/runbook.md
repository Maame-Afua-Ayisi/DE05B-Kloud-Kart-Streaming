# Runbook: Kloud Kart live shopper pipeline

For the on-call data engineer. You don't need to have seen the code. Every command runs from the repo root on the host, in **Git Bash** (Windows) or any bash shell. Nothing here asks you to type or print a credential: the scripts read `.env`, which you never open in front of anyone.

> **First, in every new Git Bash terminal:** `export MSYS_NO_PATHCONV=1`. Git Bash otherwise rewrites any argument starting with `/` (such as `/opt/kloudkart/...`) into a Windows path, and the `docker compose exec` commands below fail with a confusing "file not found". The commands below also carry the prefix themselves, so each works on its own. The `scripts/*.sh` set it for you. PowerShell doesn't need it: drop the `MSYS_NO_PATHCONV=1` prefix there. Found in a cold-read practice drill, 2026-12-18.

## 1. What is running

```
storefront ──CSV files every ~3 s──▶ landing/            (host folder, mounted in the spark container)
                                        │
             spark container: spark_ingester.py (Spark Structured Streaming, query "stream_v1")
               every 5 s: list new files → parse → ONE PostgreSQL transaction per batch
               processed files are moved to checkpoints/landing_archive/
               progress kept in checkpoints/stream_v1/  (offsets/ = batches planned, commits/ = batches finished)
                                        │
             db container (PostgreSQL): raw_events, quarantine, scoreboard_minute,
                                         batch_ledger, file_ingest_log, views (scoreboard_today …)
                                        │
             kloudkart_freshness container: freshness_alert.py, every 15 s → email to Mailpit (http://localhost:8025)
             kloudkart_dashboard container: read-only page over the views + inbox (http://localhost:8050)
```

| Thing | Where |
|---|---|
| Job log | `checkpoints/logs/stream_v1.log`: one JSON line per batch (`batch_committed`) and per trigger (`progress`) |
| Monitor log | `docker logs kloudkart_freshness` |
| Alert inbox | http://localhost:8025 |
| Live dashboard (read-only, this machine only) | http://localhost:8050: how far behind the numbers are, whether the feed is flowing ("Feed idle" after 60 s without a new file, `FEED_IDLE_S`; the FEED QUIET email waits 10 min, on purpose, so it doesn't page anyone over a short gap), per-file delay against the 30 s line, purchases per minute, recent alert emails. Log: `docker logs kloudkart_dashboard` |
| Spark UI (only while the job runs) | http://localhost:4042 (host port 4042, not 4040: see `docs/machine.md`) |
| Scoreboard for the analyst | `SELECT * FROM scoreboard_today_totals;` / `scoreboard_today` / `conversion_last_15min` / `daily_purchases` |

## 2. Start, stop, status

**Start everything from cold** (after a reboot, for example): `python run_all.py up` does all of the steps below in order and stops at the first failure with a hint (`--engine python` for the plain ingester). To do it by hand:

```bash
docker compose up -d --build          # db + spark containers
bash scripts/apply_sql.sh             # safe to repeat: creates anything missing
bash scripts/start_spark_ingester.sh v1          # the streaming job, detached
bash scripts/start_freshness_alert.sh         # Mailpit + freshness monitor
bash scripts/start_dashboard.sh               # optional: read-only dashboard, http://localhost:8050
bash scripts/status.sh                # check it (section 3)
```

- **Stop the job gracefully:** `bash scripts/stop_spark_ingester.sh`. The batch in progress either commits or rolls back; both are safe.
- **Stop the monitor:** `docker rm -f kloudkart_freshness`.
- **Restart the job:** `bash scripts/stop_spark_ingester.sh && bash scripts/start_spark_ingester.sh v1`. It resumes from its checkpoint; nothing is re-counted.

> ⚠️ `start_spark_ingester.sh` refuses to start a second copy of the same version. Don't work around that.

- **What `start_spark_ingester.sh` tells you.** It waits for the job to report `query_started`, which takes 20 s to about 2 min after a long idle.
  - It prints `started stream_v1` only once the job is really up.
  - If the job dies during start-up (a bad argument, a missing table), it prints `FAILED:` with the error lines and exits 1. Fix what the error says and run it again.
  - After 3 minutes with no confirmation, it prints `WARNING` and exits 1. Then check the log yourself.
- **Restarting the freshness monitor forgets an open alert.** If you restart it while an alert is firing, no `RESOLVED` email will come for that alert (post-mortem action 5). Close it by hand in the team channel once `status.sh` shows 0 pending.

### 2a. The plain Python ingester (recommended in ADR-004)

It writes the same tables, with the same duplicate protection, as the streaming job. **Run one or the other, never both:** the database would stay correct, but the ledger and latency views get confusing.

```bash
bash scripts/stop_spark_ingester.sh                        # stop the streaming job first
bash scripts/start_python_ingester.sh                      # prints "started simple_v1" or FAILED + log tail
bash scripts/stop_python_ingester.sh                       # stop it
MSYS_NO_PATHCONV=1 docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query simple_v1 --wait-idle 120
```

- **It has no checkpoint.** "What's done" is the `file_ingest_log` table, read at start-up, so there is nothing to delete.
- **It moves each file out of `landing/` once its batch has committed**, into `landing/_archive/` (a rename on the same disk; the streaming job, which archives to `checkpoints/landing_archive/`, ignores folders starting with `_`). So the top level of `landing/` only ever holds files not yet loaded, and a file still in `landing/` minutes after it arrived means the ingester is behind or stopped. If it crashed between saving a batch and moving the files, the next start moves them (`swept_to_archive` in its first log line). **Never delete the archive while a day is provisional**: `reconcile.py` reads it to prove the day's counts.
- **Its Drill 1** is the same as section 5: kill it, start it, reconcile. Rehearsed twice with `scripts/drill1_kill_python_ingester.sh`, both 13/13.
- **Its Drill 2:** stop it, create and backfill the new table (steps 3–4 in section 6), then start it with `--scoreboards "v1,<spec>"`. This has not been rehearsed.
- **The monitor and `status.sh`** count a file as loaded whichever engine committed it. Use `bash scripts/status.sh python` for the ingester's ledger and latency. Its job-process line only knows the streaming job, so check the process with `docker compose exec spark pgrep -af python_ingester`.

## 3. Healthy, stuck or dead?

Run `bash scripts/status.sh` and compare:

| Check | Healthy | Stuck | Dead |
|---|---|---|---|
| job process | listed | listed | `NOT RUNNING` |
| ledger `age_s` (time since last committed batch) | < 15 s while files arrive | growing, files pending | growing, files pending |
| `pending` files / `oldest_pending_age_s` | 0–3 / < 15 s | rising / > 30 s | rising / > 30 s |
| checkpoint newest offset vs commit | equal, or offset = commit + 1 for a few seconds | offset = commit + 1 for minutes | offset = commit + 1 (killed mid-batch) or equal |
| p95 in the last 10 min | < 10 s | > 30 s | no new rows |
| job log | a `batch_committed` line every ~5 s | last line is old; `progress` lines with a huge `latestOffset` or `addBatch` | last line `query_terminated` with an error, or nothing new |

**A quiet feed is not a fault.** If no files arrive, nothing is pending and the job sits idle. The monitor sends a separate *FEED QUIET* notice after 10 minutes. Ask the web team whether the storefront export is running; the pipeline is fine.

## 4. Freshness alert fired: first response

The email subject is `[Kloud Kart] FIRING: shopper numbers stale (N s > 30 s)`.

**Owner:** the on-call data engineer. **Goal:** numbers fresh again within 10 minutes. Nothing is ever lost by being late, so don't rush into anything destructive.

1. **Acknowledge.** Reply in the team channel: "looking at freshness alert". Note the time.
2. **`bash scripts/status.sh`.** Read the table in section 3.
3. **Job `NOT RUNNING` (dead):**
   - `tail -5 checkpoints/logs/stream_v1.log`. Note the last error line for the post-mortem.
   - `bash scripts/start_spark_ingester.sh v1`.
   - Within about 1 minute the backlog drains: watch `pending` fall to 0 in `status.sh`.
   - Then `MSYS_NO_PATHCONV=1 docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --wait-idle 120`, which must end `RESULT: PASS`.
4. **Job running but stuck** (no `batch_committed` for more than 1 minute while files are pending):
   - **Database reachable?** `docker compose ps`: db must be `healthy`. If not: `docker compose up -d db`. The job retries 5 times, then stops. Go to step 3.
   - **CPU or memory pinned?** `docker stats --no-stream`. If spark sits at 200% CPU and the ledger shows huge batches, it's a backlog: it drains by itself. Watch for 5 minutes.
   - **Still stuck after 5 minutes:** `bash scripts/stop_spark_ingester.sh` (graceful), then `bash scripts/start_spark_ingester.sh v1`. If graceful stop fails after 30 s: `bash scripts/stop_spark_ingester.sh --kill`. That is safe: see section 5.
5. **Job running, batches committing, but latency high** (flash sale, laptop busy):
   - Check `docker stats`. Something else on the host may be eating CPU.
   - The alert reminds you every 15 minutes while it lasts and sends `RESOLVED` when 2 checks in a row are under 30 s.
   - If it lasts more than 30 minutes, record it as a capacity finding (ADR-004 has the measured limits).
6. **Monitor says the database is unreachable** (detail line in the email): fix the db container first.
7. **When `RESOLVED` arrives:** run reconcile (it must PASS) and note the duration in the incident log.

## 5. Drill 1: the job died mid-batch

What happened, in one paragraph: Spark writes `offsets/N` *before* running batch N and `commits/N` *after* it. The job writes each batch to PostgreSQL in **one transaction** that also records `(stream_v1, N)` in `batch_ledger`. If the job dies:
- **Before the PostgreSQL commit.** PostgreSQL rolls the transaction back, so nothing of batch N exists. On restart, Spark sees `offsets/N` without `commits/N` and re-runs batch N with the same files, which commits it once.
- **After the PostgreSQL commit but before `commits/N`.** On restart Spark re-runs N, finds `(stream_v1, N)` in the ledger, and skips it (`batch_skipped_already_committed` in the log).

Either way: nothing lost, nothing counted twice.

**Recovery:**
1. `bash scripts/status.sh`. Confirm `NOT RUNNING`. Note the newest offset vs commit (for example offset 812, commit 811 = batch 812 was in flight).
2. **Don't touch the checkpoint folder.** Don't delete or edit anything in `checkpoints/stream_v1/`.
3. `bash scripts/start_spark_ingester.sh v1`.
4. Wait for `query_started`, then for the first `batch_committed` or `batch_skipped_already_committed` with the in-flight batch id: `grep '"batch_id": 812' checkpoints/logs/stream_v1.log`.
5. Prove it: `MSYS_NO_PATHCONV=1 docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --wait-idle 120`. It must print `RESULT: PASS (13/13 checks)`. Save the output: `... > evidence/drill1_live_reconcile.txt`.
6. Record kill time, detection time (the alert email time) and recovery time for `postmortem.md`.

**If the whole spark container was killed or restarted** (`docker ps` shows it `Exited`, or `status.sh` can't reach it): run `docker compose up -d spark` first, then steps 1–6. The checkpoint and logs live on your disk, so nothing in them is lost. The freshness monitor runs outside the spark service and keeps alerting meanwhile; check it with `docker ps | grep kloudkart_freshness`. Rehearsed: `scripts/drill1_kill_spark_container.sh`, 13/13, alert fired 45 s after the kill.

To rehearse: `bash scripts/drill1_kill_spark_job.sh db` (kill during the PostgreSQL write), `bash scripts/drill1_kill_spark_job.sh spark` (kill between offset and commit) or `bash scripts/drill1_kill_spark_container.sh` (kill the whole container). Each writes a timeline to `evidence/drill1_*`. `bash scripts/rehearse_all_drills.sh` runs every Drill 1 and Drill 2 rehearsal from a clean state (about 30 minutes; it resets test data).

## 6. Drill 2: ship a scoreboard change the checkpoint can't absorb

Examples: 1-minute → 5-minute windows; group by city or device as well; a different window size.

**Why this design makes it safe.**
- The scoreboard is **not** kept in Spark's checkpoint. Every scoreboard row is recomputed from `raw_events` (ADR-002).
- So the new scoreboard is a **new table**, built from history with one SQL statement and then kept up to date by a new job version with a **new checkpoint**.
- The old checkpoint is archived, never edited.

**Ship it** (one command; read what it does first):

```bash
# the change, as table:window:dims   (dims: city, device, or city+device; empty = category only)
bash scripts/drill2_ship_scoreboard_change.sh v1 v2 "scoreboard_5min:5 minutes:"
bash scripts/drill2_ship_scoreboard_change.sh v1 v2 "scoreboard_minute_city:1 minute:city"
```

It does, with a timestamp per step in `evidence/drill2_v2_<time>/steps.log`:
1. **Stops v1 gracefully** and records the **cut-over point**: v1's last committed batch id, the database time, and the list of files still in `landing/`.
2. **Archives** `checkpoints/stream_v1` to `checkpoints/archive/stream_v1_<time>` (moved, not deleted).
3. **Creates** the new table and writes its SQL to `sql/NNN_<table>.sql`.
4. **Backfills** the new table from `raw_events`, all history. v1 is stopped, so nothing writes during the backfill.
5. **Starts v2** (`stream_v2`) on the new checkpoint `checkpoints/stream_v2`. It maintains **both** scoreboards (old and new) for comparison.
6. **Reconciles** both versions: every window of both scoreboards against a recount from the files, plus "rolled up to category × day, old == new".

**If step 5 fails** (the script prints `5 FAILED: stream_v2 did not start`):
- Nothing is lost. v1 is stopped, its checkpoint is archived, and the new table is backfilled. Files simply wait in `landing/`, and the freshness alert will fire within about a minute.
- Read the last lines it printed (usually a typo in the spec, or a missing table) and fix it.
- Re-run only step 5 by hand: `bash scripts/start_spark_ingester.sh v2 --scoreboards "v1,<your spec>"`.
- Then reconcile: `MSYS_NO_PATHCONV=1 docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --query stream_v1,stream_v2 --scoreboards "v1,<your spec>" --wait-idle 120`.

This happened in rehearsal on 2026-12-17: a spec containing a space was split by the start script (since fixed). v2 started 7 minutes late, caught up 43 files in its first batch, and reconcile passed 17/17 (`evidence/drill2_v2_*/steps.log`).

**After the cut-over** the freshness monitor and `status.sh` count a file as loaded if *any* version committed it, so nothing needs changing there. Use `bash scripts/status.sh v2` to see the new version's ledger and log.

**The cut-over, precisely:**
- Files v1 committed were moved to `checkpoints/landing_archive/` and are never seen by v2.
- Files still in `landing/` at cut-over (listed in `landing_files_at_cutover.txt`) are read by v2.
- Any of those that v1 had already committed insert **0 rows** (primary key), so the overlap can't double-count.
- Nothing is skipped: every file is either in v1's ingest log or v2's. `reconcile.py --query stream_v1,stream_v2` checks exactly that ("pending files" and "per-file rows").

**If the change is a sliding window** (for example the last 5 minutes, updated every minute): don't ship a new table. It's a view over `scoreboard_minute` (sum of the last 5 one-minute rows). Write the view and run reconcile.

**Roll back:**
1. `bash scripts/stop_spark_ingester.sh`
2. `mv checkpoints/archive/stream_v1_<time> checkpoints/stream_v1`
3. `bash scripts/start_spark_ingester.sh v1`

v1 resumes where it stopped. Files processed only by v2 are already in `raw_events`, and v1 doesn't re-list archived files, so the v1 scoreboard needs `MSYS_NO_PATHCONV=1 docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --repair` to pick up their windows.

## 7. Checkpoints: when is it safe to delete one?

| Situation | Delete? | Why |
|---|---|---|
| Job running | **Never** | Spark is writing it. |
| Job crashed or was killed (Drill 1) | **Never** | It holds the in-flight batch id. Restart from it. |
| `checkpoints/landing_archive/` (processed feed files, not a checkpoint) | **Never** while the pipeline is in use | It's the reconciler's copy of the feed: the proof for both drills. |
| A new version is shipped (Drill 2) | **Archive, don't delete** | Keep `checkpoints/archive/stream_v1_<time>` until the new version has run a full day and `reconcile.py` PASSes. It's your rollback. |
| New version proven (reconcile PASS after ≥ 1 day) | **Yes**, the archived one only | Nothing reads it any more. |
| Checkpoint corrupted (job won't start, error mentions `offsets` / `commits` / metadata) | **Move it aside**, then start fresh | A fresh checkpoint re-lists everything still in `landing/` (archived files aren't re-read). The primary key makes re-reads harmless. Then run `reconcile.py --repair`. |
| Test environment reset | Yes | `scripts/reset_test_env.sh --yes` (deletes everything; never on production). |

Losing a checkpoint can never double-count, because duplicates are stopped by the database, not by Spark. The risk is the opposite: files already archived aren't re-read by a fresh checkpoint, so `reconcile.py` must PASS (or be `--repair`ed) afterwards.

## 8. Reconciliation: proof the numbers are right

```bash
MSYS_NO_PATHCONV=1 docker compose exec spark python3 /opt/kloudkart/jobs/checks/reconcile.py --wait-idle 120
```

It re-reads every landed file (landing + archive) with the shared rules and compares, field by field and window by window, with PostgreSQL. Each line is `PASS` or `FAIL`, and the last line is `RESULT: PASS (n/n checks)`.

| FAIL on | Meaning | Do |
|---|---|---|
| pending files older than grace | the job isn't keeping up, or is dead | section 4 |
| per-file data rows differ | a file was read while half-written | `reconcile.py --repair` |
| raw_events missing | rows lost (half-written file, restored checkpoint) | `reconcile.py --repair` |
| raw_events unexpected / field differs | something wrote outside the pipeline | stop, investigate, don't repair |
| scoreboard window differs | the scoreboard was changed outside the pipeline | `reconcile.py --repair` (rebuilds from raw) |
| ledger ≠ rows written by the job | rows deleted or changed out of band | stop, investigate |

`--repair` only inserts what the files prove is missing and rebuilds scoreboard rows from raw events. It never deletes. A deleted row the job had written goes back under its original batch, so the ledger check passes again once everything is restored; a row the job never wrote is marked as a repair row. Each repair is kept in the `repair_log` table, and every reconcile prints "repairs on record".

## 9. Traps

- **Restarting the event generator into a live pipeline** with the same cohort re-sends old event ids (simulator behaviour, data_findings F-14). The new rows are dropped as duplicates and the scoreboard looks frozen. For tests, reset first: `scripts/reset_test_env.sh --yes`.
- **Re-upload test (`--replay`)**: processed files live in `checkpoints/landing_archive/opt/kloudkart/landing/` (Spark keeps the full source path), so replay from there: `python event_generator.py --replay checkpoints/landing_archive/opt/kloudkart/landing --out landing`.
- **Git Bash on Windows** rewrites arguments that start with `/` into Windows paths. The scripts set `MSYS_NO_PATHCONV=1`; the commands in this runbook carry it as a prefix. For anything else you type by hand, run `export MSYS_NO_PATHCONV=1` once per terminal (see the note at the top).
- **Port 4040** belongs to another lab's container on this machine; this Spark UI is on **4042**.
