# 0020: Silver quality checks and a quarantine table

Status: Accepted (Issue #41)

## Context

Bad rows must not reach the warehouse, but must still be visible. Postgres guarantees a known
account (foreign key) but nothing about `type` or `amount`, and the silver job is the first place
where events are typed. With Spark 4's ANSI mode a single malformed amount made `cast` fail
the whole day's job.

## Decision

1. The Scala silver job checks every row after decoding and dedupe, before the MERGE.
   Rules: `missing_trans_id`, `unknown_account` (not in `silver.account`),
   `unknown_type` (not PRIJEM, VYDAJ or VYBER), `missing_amount`, `amount_not_positive`,
   `missing_balance`.
2. One `reason` column lists every failed rule (`concat_ws` over one `when` per rule);
   empty means the row passed.
3. `amount` and `balance` use `try_cast`, so a malformed value becomes null and is quarantined
   instead of failing the job.
4. The account check is a broadcast left join with `silver.account` (4,500 rows).
5. Failing rows go to `silver.transactions_quarantine` (Delta, by `event_date`) with
   `replaceWhere` for the day, also when there are none. Passing rows go to silver as before.
6. The job prints `silver <date>: N passed, M quarantined`.
7. The reference tables are copied before silver in the daily pipeline (#42).

## Consequences

- Tested in throwaway Scala prototypes first, then through the real path: of 4 rows on
  2026-12-24, 1 passed and 3 were quarantined (`unknown_type`, `amount_not_positive`,
  `unknown_account`). After the reference copy picked up the new account, a re-run of the day
  moved that row to silver and its stale quarantine row disappeared.
- Re-running a clean day gives 0 quarantined and no new silver version.
- A late-arriving account heals by re-running the day after the next reference copy.
- dbt tests caught what no row check can see: the demo account had no owner, so
  `dim_account` and the fact would have failed `not_null` until an OWNER disposition was added.
- Not checked: balance consistency across rows (previous balance plus or minus amount); it
  needs a window over earlier days.

## Alternatives not chosen

- Turning ANSI mode off: every bad cast in the job would become a silent null.
- Dropping bad rows: nothing to inspect or re-run.
- Appending to the quarantine with a timestamp: re-runs pile up duplicates.
- Checks in dbt only: bad rows would already be in silver.