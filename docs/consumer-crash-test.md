# Consumer crash test (Issue #25)

Phase 3 goal: killing and restarting the consumer loses and duplicates nothing.

## Method

`tests/account_consumer/test_consumer_crash.py` (skipped unless `RUN_CRASH_TEST=1`) runs
against the full Docker Compose stack:

1. Send 1,000 transfers of 1.00 through `POST /transfers`, around a ring of 10 accounts
   (each account sends and receives the same amount, so balances do not change).
2. After 500 transfers, `docker compose kill account-consumer` (SIGKILL: no cleanup, no
   offset commit, no clean exit from the consumer group). Sending continues.
3. Wait 5 s, then `docker compose start account-consumer` and wait until every outbox
   event has been applied.
4. Check that exactly 2,000 new events were counted (2 per transfer) and that no account's
   `consumer.account_totals` differs from an aggregate over `berka.outbox`.

```bash
set -a; source .env; set +a
RUN_CRASH_TEST=1 pytest -s tests/account_consumer/test_consumer_crash.py
```

## Result (2026-12-11)

| Measure | Value |
|---|---|
| Transfers sent | 1,000 in 9.1 s (110/s, 220 events/s) |
| Events applied before the kill | 840 |
| Peak lag (events not yet applied at restart) | 1,160 |
| Gap with nothing applied | 45.0 s |
| Catch-up after the consumer rejoined | 1,160 events in 0.58 s (~2,000 events/s) |
| New events counted | 2,000 (expected 2,000) |
| Accounts that differ from the outbox | 0 |

## What it shows

- Nothing lost: offsets are committed only after the database commit (ADR 0006), so
  every event the dead consumer had not finished was delivered again.
- Nothing duplicated: a redelivered event finds its id in `consumer.processed_events`
  and is skipped, in the same transaction as the totals update.
- The 45 s gap is Kafka's default `session.timeout.ms`: after a SIGKILL the broker
  waits that long before giving the dead member's partitions to the restarted one.
  Static membership (`group.instance.id`) or the KIP-848 rebalance protocol would
  shorten it; not needed for one consumer.
- Whether this kill landed in the narrow window between the database commit and the
  offset commit is random. That case is covered by the #23 run that rewound the group
  and redelivered all 106,132 events without changing the totals.

