# 0019: Backdated replay with a simulated clock

Status: Accepted (Issue #40)

## Context

Daily jobs and backfills need several days of transactions, but the replayer stamped every
row with the time it was inserted, so all data landed on one day. The history must still
travel the normal path (Postgres row + outbox event, Debezium, Kafka, bronze).

## Decision

1. `replay_trans` takes `--days N --rows-per-day M`. It writes exactly N x M rows over the N
   days before today (UTC), ending yesterday, then stops. Without the flags it replays live.
2. A simulated clock gives row k the time `first_day 00:00 UTC + k / M days`, so rows are
   spread evenly and stay in time order (balances per account keep their order).
3. The INSERT always takes `created_at` from Python; `date` is its UTC date. The outbox event
   gets the same value through `returning`.
4. The replay starts at the first row of `trans.asc`, as a live replay does.

## Consequences

- `--days 7 --rows-per-day 2000` wrote 2,000 rows on each of 12-17 to 12-23. All 14,000 events
  reached bronze, and silver and gold built for each day; the fact grew from 68,138 to 82,138
  rows through its incremental MERGE.
- The spend stream dropped none of them: its watermark follows the newest event time it has
  seen (it was at 12-15), and the backdated events arrived in order, moving it to 12-23 23:48.
  A later backdated replay over older days would be dropped from the spend windows (bronze
  keeps them).
- In live mode `date` is now the UTC date of `created_at` instead of the laptop's local date,
  so `date` always matches Spark's `event_date`.
- The same Berka rows are replayed again with new `trans_id`s; fine for pipeline tests.
- The silver and gold jobs still run one day at a time (14 runs for the week); #43 makes that
  one command.

## Alternatives not chosen

- Insert now, then `update` `created_at`: the outbox event would already carry the old time.
- Round-robin over the days: every day fills at once, but each account's balances jump back
  and forth in time, so the daily closing balance makes no sense.
- Shifting Berka's own 1990s dates: realistic spread, but the volume per day is uneven and
  depends on the source.