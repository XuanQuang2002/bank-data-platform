# 0022: Backfill with Airflow and a fact lookback from the run date

Status: Accepted (Issue #43)

## Context

A fix or a late load must be replayable for a range of past days with one command, and the
result must equal running each day on its own. The daily DAG (ADR 0021) already takes its day
from `{{ ds }}`, but the fact's incremental filter re-read only its own last day
(`event_date >= max(event_date)`), so an older day replayed would never reach the fact.

## Decision

1. Backfills use Airflow 3's `airflow backfill create`: the scheduler creates one ordinary run
   per logical date, with the same sensor, retries and deadline as a daily run.
2. `--max-active-runs 1`: one day at a time. Parallel Spark jobs do not fit in 12 GiB, parallel
   MERGEs into `silver.transactions` could conflict, and every dbt run shares one Thrift Server.
3. `--reprocess-behavior completed`: days that already succeeded are run again, so the same
   command also replays a fix.
4. The DAG passes `RUN_DATE={{ ds }}` to the dbt container; `fact_transaction` re-reads
   `event_date >= RUN_DATE` when it is set, and keeps the `max(event_date)` rule otherwise
   (dbt from a laptop).

## Consequences

- Backfilling 2026-12-17 to 2026-12-23 took 747 s; running it again took 733 s. Silver and the
  quarantine made no commit; gold and the fact made new versions that differ by 0 rows both ways
  ([write-up](../backfill-test.md)).
- Each backfill run of day D re-reads the fact from D to the latest day: 14,002 rows for 12-17,
  2,002 for 12-23. Fine at this size; at scale the lookback would be capped (Phase 8).
- The scheduler starts no runs of a paused DAG, backfill runs included, so the DAG must be
  unpaused during a backfill.
- `dim_customer` is a snapshot of today's clients; a backfill does not rebuild past history.

## Alternatives not chosen

- A shell loop over `docker compose run` per date: no retries, no record in Airflow, and not the
  path the daily pipeline takes.
- `dbt build --full-refresh` on backfill runs: always correct, but rebuilds the whole fact for
  every day and differs from the daily path.
- `catchup=True`: only fills missed schedule intervals after downtime; it cannot replay days that
  already succeeded.
