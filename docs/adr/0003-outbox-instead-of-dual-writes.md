# 0003: Outbox instead of dual writes

Status: Accepted (Issue #18). Payload shape superseded by 0005.

## Context

Other systems (fraud detection, the warehouse) must hear about every transfer. If the API
wrote to Postgres and then published to Kafka, a crash between the two writes would leave
a transfer with no event, or an event with no transfer. Postgres and Kafka cannot share
one transaction, so this "dual write" can never be made safe in the API.

## Decision

1. Every transfer also inserts its events into `berka.outbox`, in the same database
   transaction as the `trans` rows. Both commit or neither does.
2. One event per `trans` row, so a transfer writes two:
   - `aggregatetype = 'account'`, `aggregateid` = the row's `account_id` (the Kafka key),
   - `type = 'TransactionPosted'`, `payload` = the transaction as the API returns it.
3. Column names follow Debezium's outbox defaults (`id`, `aggregatetype`, `aggregateid`,
   `type`, `payload`), so in Phase 3 the Debezium Outbox Event Router can read the table
   from the Postgres log and publish to Kafka with little configuration.
4. The API never talks to Kafka.

## Consequences

- No lost or phantom events: an event exists exactly when its transfer committed.
- Keying by `account_id` keeps each account's events in order on one Kafka partition.
- A retried request (same `Idempotency-Key`) returns the saved response early, so it
  writes no new events.
- Events reach Kafka a little later (after commit, via the log), not instantly.
- Rows are kept for now. A common production pattern deletes each row in the same
  transaction right after inserting it; Debezium still sees the insert in the log.
- The replayer writes `trans` directly and creates no events. Phase 3 decides whether
  replayed rows are captured by CDC on `trans` or written to the outbox too.

## Alternatives not chosen

- Publish to Kafka from the API after commit: lost events if the API crashes in between.
- CDC on `trans` only: works, but every consumer is then coupled to the table's columns;
  the outbox gives a stable event shape that can change independently of the schema.