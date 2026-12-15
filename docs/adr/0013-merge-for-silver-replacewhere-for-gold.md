# 0013: Insert-only MERGE for silver, replaceWhere overwrite for gold

Status: Accepted (Issues #32, #33, #35)

## Context

Every batch job must be idempotent: a retry or a backfill for the same day must give the same
table. Silver holds one row per transaction; gold holds one row per account and day, computed
from silver. The two layers change in different ways: silver only ever gains rows (a late
event adds one), while a gold row is a total that changes whenever its day's input changes.

## Decision

1. Silver: `MERGE` on (`event_date`, `trans_id`) with only `whenNotMatched().insertAll()`.
   The day is deduplicated on `trans_id` before the merge.
2. Gold: recompute the whole day from silver and write it with `mode("overwrite")` and
   `replaceWhere "event_date = '<day>'"`, partitioned by `event_date`.

## Consequences

- Silver re-run: every row already matches, so the MERGE writes nothing and Delta makes no
  commit (#35: version stayed at 1 after 3 re-runs). Late rows are inserted once; existing
  rows are never changed or removed.
- Gold re-run: one atomic commit removes the day's file and adds the new one. The data is the
  same (#35: 0 rows differ between versions), but each run adds a Delta version.
- `event_date` is in the MERGE key, so Delta only reads that day's silver partition.
- Silver is never corrected in place: a changed source row would need an update rule.
  The outbox events are immutable, so this does not happen today.
- `replaceWhere` makes Delta check every written row: a row for another day fails the write
  instead of landing in the wrong partition.

## Alternatives not chosen

- MERGE for gold (update matched, insert new): more complex, and it would not remove an
  account that no longer has transactions that day. Recomputing the day is simpler and always
  matches silver.
- Overwrite for silver: a re-run would have to rebuild the day from bronze each time, and
  bronze is not partitioned by date (it reads all events since `--date`). MERGE only adds what
  is missing.
- Dynamic partition overwrite (`partitionOverwriteMode=dynamic`): overwrites only the days in
  the data, so a day with no rows would silently keep stale data. `replaceWhere` names the day.
- Plain append: a re-run would duplicate every row.