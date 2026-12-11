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

## Account consumer (Issues #23, #25)

One database commit and one synchronous offset commit per message.

| Run                                  | Events  | Time   | Events/sec | Notes                                    |
| ------------------------------------ | ------- | ------ | ---------- | ---------------------------------------- |
| Whole topic, consumer on the Mac     | 106,132 | ~123 s | ~860       | Through `localhost:9092`, first run (#23) |
| Catch-up after a crash, in Docker    | 1,160   | 0.58 s | ~2,000     | Container on the Docker network (#25)    |

Crash recovery (#25): peak lag 1,160 events; nothing was applied for 45.0 s after the
restart, which is Kafka's default `session.timeout.ms`. Details in
[consumer-crash-test.md](consumer-crash-test.md).

