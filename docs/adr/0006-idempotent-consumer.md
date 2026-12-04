# 0006: Idempotent consumer with offsets committed after the database

Status: Accepted (Issue #23)

## Context

Kafka delivers each message at least once. A consumer that crashes after saving its work
but before committing its offset gets the same message again on restart. If it simply
adds the amount again, the per-account totals are wrong.

## Decision

1. Every event is identified by the `id` header that the Outbox Event Router copies from
   `berka.outbox.id`.
2. For each message, the consumer opens one database transaction:
   - insert the event id into `consumer.processed_events` (`on conflict do nothing`);
   - if the row was new, update `consumer.account_totals`;
   - commit.
3. Only after that commit does the consumer commit the Kafka offset
   (`enable.auto.commit=false`, one synchronous commit per message).
4. `net_amount` adds `PRIJEM` (credit) and subtracts `VYDAJ` and `VYBER` (debit, cash
   withdrawal).
5. The tables live in their own `consumer` schema: the consumer owns them, and Debezium
   only watches `berka.outbox`, so these writes never return to Kafka.

## Consequences

- A crash at any point loses nothing and double-counts nothing: before the database
  commit nothing was saved, and after it the redelivered event finds its id and is skipped.
- One offset commit per message costs a network round trip each; fine at about 100
  events/s. Committing every N messages is faster and stays correct, because duplicates
  are already skipped.
- `processed_events` grows forever; production systems delete old ids after the
  topic's retention period.

## Alternatives not chosen

- Auto-commit offsets: the offset can be committed before the database write, so a
  crash loses the event.
- Kafka transactions (exactly-once): only covers Kafka-to-Kafka; the totals are in
  Postgres, outside the Kafka transaction.
- Dedup by `trans_id`: works for this event type only; the event id works for any event.