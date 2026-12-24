# 0018: Incremental transaction fact, and marts on gold

Status: Accepted (Issue #39)

## Context

The star schema needs a transaction fact joined to `dim_account`, `dim_customer` (SCD2,
ADR 0017) and `dim_date`, plus marts for daily balances and Customer 360. A second
`dbt build` must change no rows. Gold already has per-account daily totals and closing
balances, computed and unit-tested in PySpark (ADR 0013).

## Decision

1. `fact_transaction` is an incremental Delta model: `merge` on `trans_id`, partitioned by
   `event_date`. An incremental run reads only `event_date >= max(event_date)` of the fact,
   so the last day is read again and late rows for that day are merged.
2. `customer_key` is the owner's customer version valid at `created_at` (point-in-time
   join on `valid_from` / `valid_to`).
3. Left joins to the dimensions, with `not_null` and `relationships` tests on every key,
   so a broken lookup fails a test instead of dropping rows.
4. `mart_daily_balance` reads `gold.daily_account_balance` through a staging view and adds
   the owner and district. The closing-balance rule stays in one place.
5. `mart_customer_360` has one row per current customer. It joins accounts by `client_id`,
   so history before a customer's latest version still counts.
6. `spark-thrift` runs with `spark.databricks.delta.optimizeMetadataQuery.enabled=false`.

## Consequences

- Tested in a throwaway prototype first: a late row and a new day were merged with no
  duplicates, and transactions before and after a district change got the old and new
  customer version.
- A second `dbt build` gives identical content in every table (`EXCEPT ALL` between Delta
  versions is empty both ways). Tables are still rewritten, so each build adds a Delta version.
- A row for a day before the fact's latest day is not picked up by an incremental run;
  `dbt build --full-refresh` rebuilds the fact from staging (used by the backfill, #43).
- The Thrift Server sets `spark.sql.datetime.java8API.enabled=true`; with it, Delta 4.4.1's
  metadata-only `min`/`max` on a date column fails with a `ClassCastException`. Turning the
  shortcut off makes those queries read the data: a little slower, correct. Batch jobs are
  not affected.
- The marts depend on the gold job having run for the same days.

## Alternatives not chosen

- `insert_overwrite` by `event_date`: simpler, but replaces whole days instead of merging
  on the business key.
- Recomputing daily balances from the fact in SQL: self-contained, but the same rule would
  live in PySpark and SQL.
- Joining Customer 360 by `customer_key`: would only count transactions since the
  customer's latest version.