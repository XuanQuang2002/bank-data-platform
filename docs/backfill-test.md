# Backfill test (Issue #43)

Phase 7 goal: one command backfills a week of data.

## Method

1. Week 2026-12-17 to 2026-12-23: the 7 backdated days from #40, 2,000 transactions each,
   all closed (the sensor's check passes at once).
2. Record the latest Delta version of silver, the quarantine, gold and the fact.
3. Run the backfill once, compare every table with its version before (`EXCEPT ALL` both ways,
   `describe history`). Then run the same command again and compare with the first result.

The one command, from the repo root:

    docker compose exec airflow-scheduler airflow backfill create --dag-id daily_pipeline \
      --from-date 2026-12-17 --to-date 2026-12-23 \
      --reprocess-behavior completed --max-active-runs 1

`--reprocess-behavior completed` also reruns days that already succeeded (12-23 had a scheduled
run). `--max-active-runs 1` runs one day at a time: parallel Spark jobs would not fit in 12 GiB,
and parallel MERGEs into `silver.transactions` could conflict. The DAG must be unpaused:
the scheduler does not start runs, backfill runs included, of a paused DAG.

## Result (2026-12-25)

| Table | Before | Backfill 1 | Backfill 2 | Rows that differ |
|---|---|---|---|---|
| `silver.transactions` | v10 | no commit | no commit | 0 |
| `silver.transactions_quarantine` | v5 | no commit | no commit | 0 |
| `gold.daily_account_balance` | v15 | v16-v22, one WRITE per day | v23-v29 | 0, both ways |
| `analytics.fact_transaction` | v14 | v15-v21, one MERGE per day | v22-v28 | 0, both ways |

The week has 14,000 transactions in silver and in the fact, and 4,392 gold rows; the fact
total stays 82,140.

## Why it works

- Each backfill run is an ordinary daily run with `{{ ds }}` set to its day, so it equals a
  single-day run by construction.
- Silver is an insert-only MERGE: nothing new, no commit. Gold replaces the day with
  `replaceWhere`: a new version with the same rows (see the batch re-run test, #35).
- The fact re-reads from the run's day: Airflow passes `RUN_DATE={{ ds }}` to dbt, and the
  incremental filter becomes `event_date >= RUN_DATE`. The run for 12-17 merged 14,002 source
  rows (12-17 to 12-24), the run for 12-23 merged 2,002. Before this change, every run would
  have re-read only the fact's last day, and a corrected older day would never reach the fact.

## Not covered

- A real correction: the week's data did not change, so the test proves the backfill is
  idempotent, not that a fix flows through. The fact filter is what makes that possible.
- `dim_customer` is an SCD2 snapshot of today's clients; a backfill does not rebuild history
  as it looked on the backfilled day.
- Deadlines: all 7 runs are queued when the backfill starts, and deadlines count from the
  queued time, so a backfill longer than an hour may raise alerts for its last runs (not tested).
