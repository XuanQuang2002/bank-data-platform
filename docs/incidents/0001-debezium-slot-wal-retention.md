# Incident 0001: Debezium replication slot holds WAL while the outbox is quiet

Issue #26 · 2026-12-11 · Caused on purpose and fixed

## Symptom

The `debezium` replication slot held 52 MB of WAL after a quiet week, then 105 MB after a
test, and did not release it for more than 30 minutes, although the connector was
RUNNING and healthy. Postgres has `max_slot_wal_keep_size = -1` (no limit), so the held
WAL would keep growing until the disk was full.

Measured with `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)` from
`pg_replication_slots`.

## Root cause

Postgres keeps all WAL from the slot's `confirmed_flush_lsn` onwards until the consumer of
the slot confirms it has read further. Debezium confirms only when it processes a change
from its publication, which held only `berka.outbox`. With a filtered publication,
Postgres sends Debezium nothing for other tables, so writes elsewhere in the database
(the account consumer's tables, test runs, a filler table) moved the WAL forward while
Debezium had nothing newer to confirm.

## Reproduction

1. Slot lag 1,226 kB, outbox quiet.
2. Create and drop `public.wal_filler` (500,000 rows, about 100 MB of WAL); the table is
   not in the publication.
3. Slot lag 105 MB, still 105 MB more than 30 minutes later.

## Fix

1. First attempt, `heartbeat.interval.ms = 10000` alone: heartbeats reached
   `__debezium-heartbeat.bank` every 10 s, but every one carried the LSN of the last outbox
   commit (`0/7999FED0`). `confirmed_flush_lsn` did not move and the lag grew to 208 MB.
   A heartbeat can only confirm a position Debezium has received.
2. Working fix: `heartbeat.action.query` upserts the single row of
   `berka.debezium_heartbeat` every 10 s, and the table is in `table.include.list`
   (Debezium added it to the publication itself). Each beat is a real captured change, so
   Debezium receives the current WAL position and confirms it.
3. A predicate (`TopicNameMatches` on `bank.berka.outbox`) applies the Outbox Event Router
   only to outbox rows; heartbeat records go to their own small topics.

Result: 208 MB fell to 1,848 bytes at the next beat. Repeating the 100 MB filler left
106 kB a minute later. A transfer still produced 2 messages on `outbox.event.account` with
the same schema version (2), and the consumer's totals still matched the outbox.

## Prevention

- Watch slot lag: the query above now, an alert in Grafana in Phase 9.
- Every Debezium Postgres connector whose captured tables can be quiet needs a heartbeat
  that writes to a captured table, not only `heartbeat.interval.ms`.
- `max_slot_wal_keep_size` would cap the WAL a slot can hold, but a slot over the cap is
  invalidated and Debezium then needs a new snapshot. Left unlimited here on purpose: a
  disk alert is better than silently losing the slot. A team might choose the cap if
  disk-full is the bigger risk.