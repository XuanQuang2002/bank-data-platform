# 0015: Reference tables copied whole, birth_number replaced, read-only source login

Status: Accepted (Issue #36)

## Context

The customer and account dimensions (Phase 6) need the Berka reference tables (`account`,
`client`, `disp`, `district`, `card`, `loan`) in the lakehouse. They are small (77 to 5,369
rows) and have no "changed at" column. `client.birth_number` is PII: `YYMMDD`, with 50 added
to the month for women. The batch job reads the source database, which the transaction API
also writes to.

## Decision

1. A PySpark job reads each table over JDBC and overwrites `s3a://lakehouse/silver/<table>`
   (Delta, `mode("overwrite")`) on every run. The tables are registered as `silver.<table>`.
2. `birth_number` is not copied. Silver `client` gets `birth_date` and `gender` derived from
   it, which is all the customer dimension needs.
3. The job logs in as `lake_reader`, a role with `SELECT` on only these six tables. The
   password is a JDBC property, not part of the URL.

## Consequences

- A re-run gives the same tables (live run: all 6 tables equal to Postgres, 0 rows different
  between the two versions). Delta keeps the old versions, so an overwrite can be undone.
- The raw birth number never reaches S3, so the lake holds less PII. Birth date and gender
  remain, which are still personal data and stay in silver/gold, not in public outputs.
- An impossible birth number fails the job (Spark 4 ANSI mode), instead of writing a null.
  All 5,369 real values convert (born 1911 to 1987).
- A bug or a leaked password in the batch job cannot change or drop source data; `lake_reader`
  gets `permission denied` on writes and on other tables such as `berka.trans`.
- The six tables are read one after another, not in one snapshot. That is fine while they
  only change through `load_berka`; if they were updated live, the copy could mix two states.

## Alternatives not chosen

- Copy `birth_number` as-is and handle it in dbt: simplest, but raw PII would sit in the lake.
- Hash `birth_number`: still joinable, but birth date and gender would be lost.
- Incremental copy (CDC or a watermark column): needed for big or busy tables, but these are
  small and have no change column.
- Reuse the `bank` admin login: no new secret, but the job could write to or drop source tables.