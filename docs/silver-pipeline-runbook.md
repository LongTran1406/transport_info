# Silver pipeline runbook

How to deploy and operate the two Silver DAGs so that runs process the right
data the first time, and you never have to clean up runs by hand.

| DAG | Schedule (Sydney) | Each run processes |
|---|---|---|
| `silver_schedule_transformation` | daily 06:00 | the latest Bronze schedule ZIP fetched in the previous 06:00 → 06:00 window |
| `realtime_hourly_pipeline` | hourly at :00 | all Bronze realtime files from the previous hour, checked against the newest Silver schedule; then rebuilds the Gold tables for the service days in that hour |

Realtime depends on schedule: every realtime run needs a Silver schedule run
with non-empty `trips`, `routes` and `stops`, or it fails.

## Three rules

1. **Never trigger a Silver DAG manually to process past data.** A manual run
   always processes the *last complete* interval, not the one you want. Use
   **Clear** on the existing run instead (see [Reprocessing](#reprocessing)).
2. **Deploying new code does not change existing output.** Airflow never
   re-runs a finished run. After a logic fix, clear the affected runs.
3. **Schedule first, realtime second.** Realtime must not run until Silver
   schedule has a good run.

## First deployment on a server

### 1. Find the start dates

Both DAGs catch up every missed interval from their start date, so the start
date must be where Bronze data begins. Earlier dates create runs that can only
fail.

The paths below are under `${DATA_DIR:-./data}` on the host. All names in
Bronze are UTC; Sydney is UTC+11 in summer (AEDT) and UTC+10 in winter (AEST).

**Schedule** — list the Bronze schedule ZIPs:

```
ls <DATA_DIR>/minio/bronze/gtfs/schedule/
```

Take the first `run_id=YYYYMMDD_HHMMSS` from which ZIPs arrive daily and
convert it to Sydney time:

- before 06:00 Sydney → use **06:00 on the previous day**
- at or after 06:00 Sydney → use **06:00 on the same day**

Example: `run_id=20261203_141721` = 2026-12-04 01:17 Sydney (before 06:00)
→ `SILVER_SCHEDULE_START_DATE=2026-12-03T06:00`.

**Realtime** — list the Bronze realtime hours:

```
ls <DATA_DIR>/minio/bronze/gtfs/realtime/vehicle_positions/
ls <DATA_DIR>/minio/bronze/gtfs/realtime/vehicle_positions/date=<first date>/
```

Take the first `date=…/hour=…` from which data is continuous and convert that
UTC hour to Sydney time.

Example: `date=2026-12-03/hour=14` = 2026-12-04 01:00 Sydney
→ `REALTIME_PIPELINE_START_DATE=2026-12-04T01:00`.

### 2. Set `.env`

```
SILVER_SCHEDULE_START_DATE=<from step 1>
REALTIME_PIPELINE_START_DATE=<from step 1>
```

If either is missing, the DAG shows an import error (`KeyError`) in the UI.
Set them **before** the first deploy: once a DAG has runs, moving its start
date earlier does not create the earlier runs.

### 3. Build and start

The DAG code is baked into the Airflow image, so every code change needs a
rebuild:

```
docker compose up -d --build
```

(or build and push `sti-airflow`, then `docker compose pull && docker compose up -d`).

### 4. Pause realtime before it starts

In the Airflow UI, switch **off** `realtime_hourly_pipeline`. New DAGs
start unpaused (`DAGS_ARE_PAUSED_AT_CREATION=false`), so do this immediately.

### 5. Let schedule catch up and check it

Wait for `silver_schedule_transformation` to finish its catch-up runs. Days
without a Bronze ZIP fail with `No Bronze ZIP found for this data interval` —
that is expected.

Then open the **latest green** run's log and check the upload lines. Every
valid table must have rows; in particular:

```
Uploaded <tens of thousands> rows to s3://silver/gtfs/schedule/run_id=…/trips.parquet
```

A green run can still have quarantined everything. If any valid table has
0 rows, stop: fix the transform, rebuild, and clear that run before going on.

### 6. Unpause realtime

Switch `realtime_hourly_pipeline` back **on**. It processes every hour
from its start date, one at a time, oldest first, then continues hourly.

Hours with no Bronze files fail with `No Bronze realtime files for this data
interval` — those are real gaps in collection, not pipeline bugs.

## Day-to-day operation

- Do nothing: the scheduler runs schedule at 06:00 and realtime every hour.
- Keep the poller healthy. An hour with no Bronze files can never be
  processed. Set `ALERT_EMAIL` and the SMTP settings in `.env` so the Bronze
  freshness DAG emails you when the poller stops, and treat that email as
  urgent.
- Bronze is deleted after 30 days. Anything not processed by then is lost.

## Reprocessing

Use this after a code fix, or when a run failed for a reason that is now
resolved. Always **clear** existing runs; never trigger new ones.

1. Rebuild and redeploy (step 3 above).
2. Clear schedule runs first, wait for them to finish, then clear realtime.

**UI:** open the run in the Grid view → **Clear** → **Clear existing tasks**.
Pick the run by its **Data interval start**, not its run ID.

**CLI** (PowerShell: keep it on one line; `\` is not a line continuation):

```
docker compose exec airflow airflow tasks clear silver_schedule_transformation -s <interval start UTC> -e <interval start UTC> --yes
docker compose exec airflow airflow tasks clear realtime_hourly_pipeline -s <first interval start UTC> -e <last interval start UTC> --only-failed --yes
```

`-s`/`-e` are interval **starts** in UTC — the date in a scheduled run ID such
as `scheduled__2026-12-04T06:00:00+00:00`. Cleared realtime runs execute one
at a time (`max_active_runs=1`).

Rerunning an interval overwrites its Silver output. If the rerun fails, the
cleanup step deletes that interval's output, so fix the cause before
clearing again.

## After an outage

| What was down | What to do |
|---|---|
| Airflow | Nothing. Catch-up creates and runs the missed intervals when it restarts. |
| MinIO or a transform bug | Fix it, then clear the failed runs with `--only-failed`. |
| Poller | Nothing can recover those hours. Fix the poller; the affected realtime hours stay red. |

## Troubleshooting

| Error in the log | Meaning | Action |
|---|---|---|
| `No Bronze ZIP found for this data interval` | No schedule ZIP was fetched in that 06:00 → 06:00 window | Expected for days without a ZIP. If it was a manual run, use Clear on the right run instead. |
| `No Bronze realtime files for this data interval` | No poller files for that hour | Expected for collection gaps. If it was a manual run, use Clear on the right run instead. |
| `No Silver schedule run found at or before the trigger time` | Realtime ran before any Silver schedule existed | Finish step 5, then clear the failed realtime runs. |
| `Empty Silver schedule tables: [...]` | The Silver schedule run quarantined every row of that table | Check the quarantine reasons in `quarantine/gtfs/schedule/run_id=…/quarantine/<table>.parquet`, fix the transform, redeploy, clear the schedule run, then clear the realtime runs. |
| `KeyError: 'SILVER_..._START_DATE'` (DAG import error) | Missing `.env` key | Add it (step 2) and restart Airflow. |

## Where output goes

```
silver/gtfs/schedule/run_id=<UTC fetch time>/<table>.parquet
quarantine/gtfs/schedule/run_id=<UTC fetch time>/quarantine/<table>.parquet

silver/gtfs/realtime/<feed>/date=YYYY-MM-DD/hour=HH/<feed>.parquet
quarantine/gtfs/realtime/<feed>/date=YYYY-MM-DD/hour=HH/quarantine/<feed>.parquet
```

`<feed>` is `vehicle_positions` or `trip_updates`. Realtime dates and hours
are UTC.
