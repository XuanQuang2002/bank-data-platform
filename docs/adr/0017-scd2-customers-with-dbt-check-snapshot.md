# 0017: SCD2 customers with a dbt check snapshot

Status: Accepted (Issue #38)

## Context

`dim_customer` must keep the history of each customer (for example a move to another
district), so a transaction can be joined to the customer as they were at that time.
`silver.client` is a full overwrite of the Postgres table on every copy (ADR 0015): it holds
only today's values and has no `updated_at` column.

## Decision

1. A dbt snapshot `snap_client` on `source("silver", "client")`, `strategy: check`,
   `check_cols: all`, `unique_key: client_id`, stored as Delta in `analytics`.
2. `dim_customer` reads the snapshot and adds business columns: `customer_key` (the
   snapshot's `dbt_scd_id`), `valid_from`, `valid_to`, `is_current`, and the district name
   and region.
3. Each customer's first version gets `valid_from = 1900-01-01` instead of the first snapshot
   time, so transactions older than the warehouse still find a customer version.
4. The open version has `valid_to` null; `is_current` is `valid_to is null`.
5. Test: `unique` on `client_id` where `is_current` (one current row per customer).

## Consequences

- Tested in a throwaway prototype first, then as a demo: client 1 moved from district 18
  (Pisek) to 1 (Prague) in Postgres; after the reference copy and `dbt build` the Pisek row
  was closed and a Prague row opened. A build with no change adds no rows.
- History exists only from the first snapshot on; changes between two snapshot runs that cancel
  out are never seen.
- `check_cols: all` compares every column on every run; fine for 5,369 clients.
- A client deleted in Postgres keeps an open row (`hard_deletes` is not set).

## Alternatives not chosen

- `strategy: timestamp`: cheaper, but needs a reliable `updated_at`, which Berka does not have.
- A hand-written MERGE model: more code and more ways to get the close/open logic wrong.
- SCD2 in the PySpark reference job: history would live outside the warehouse, away from its
  tests.