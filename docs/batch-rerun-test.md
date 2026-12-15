# Batch re-run test (Issue #35)

Phase 5 goal: re-running a job for the same day gives identical output.

## Method

1. Pick a complete day: 2026-12-14. The last event for that day reached bronze at 07:16:36 UTC,
   and the replayer writes events at "now", so no new rows for that day can arrive.
2. Run silver twice, then gold twice, for `--date 2026-12-14` (`docker compose run --rm spark-batch`).
   Silver runs first, so gold's input is fixed while gold is tested.
3. Compare Delta versions with time travel (`versionAsOf`): `EXCEPT ALL` both ways, row counts,
   and `describe history` (operation, files added and removed).
4. Check gold against silver: transaction count, accounts, debit and credit totals.

## Result (2026-12-15)

| Job | Run | Delta version | Rows for the day | Compared with the version before |
|---|---|---|---|---|
| Silver | first run (14 Dec, 09:52) | 1: MERGE, 68,138 inserted | 68,138 | - |
| Silver | 3 re-runs | still 1: no commit | 68,138 | table unchanged |
| Gold | run 1 | 2: WRITE, 1 file replaced | 1,166 | 0 rows differ, both ways |
| Gold | run 2 | 3: WRITE, 1 file replaced | 1,166 | 0 rows differ, both ways |

Gold version 3 matches silver: 68,138 transactions, 1,166 accounts, debits 200,588,431.45,
credits 267,972,688.10.

## Why it works

- Silver is an insert-only MERGE on (`event_date`, `trans_id`). On a re-run every row already
  matches, so the MERGE writes 0 files and Delta makes no commit: the table version does not
  move. If late rows for the day arrive, a re-run inserts only those rows.
- Gold overwrites one partition with `replaceWhere "event_date = '<day>'"`. A re-run removes the
  day's file and writes the same rows again, in one atomic commit. The version moves, but the
  data is the same, and older versions stay readable with time travel.

See ADR 0013 for why the two layers use different methods.

## Not covered

- Late rows: the test day was complete. A re-run after late rows would change silver (by
  design) and then gold.
- Silver reads all bronze since `--date` (about 104,000 rows to keep 68,138), because bronze is
  not partitioned by date. Fine at this size, a point to revisit in Phase 8.