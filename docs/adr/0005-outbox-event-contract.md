# 0005: Outbox event contract

Status: Accepted (Issue #22). Supersedes the payload part of decision 2 in 0003.

## Context

Debezium's Outbox Event Router expands the JSON `payload` into an Avro record and infers
its schema from each message. Fields that are null are left out of the inferred schema.
In `berka.trans`, `operation`, `k_symbol` and `bank` are null in 17%, 51% and 74% of rows,
so events would come in many shapes and Schema Registry would hold many versions of the
same event. Spark (Phase 4) decodes Avro with one fixed schema.

## Decision

1. A `TransactionPosted` event carries only fields that are never null:
   `trans_id, account_id, date, type, amount, balance, created_at`.
2. Every writer to `berka.trans` (the API and the replayer) writes this event to
   `berka.outbox` in the same transaction as the row. Debezium captures only `berka.outbox`.
3. A test compares the whole payload, so the contract can only change on purpose.

## Consequences

- One stable, typed Avro schema for the topic.
- `operation`, `k_symbol`, `bank` and `account` are not in the event. No planned stream
  consumer needs them; the warehouse can read them from Postgres.
- Adding a field later is a schema change: new fields must be optional with a default, so
  Schema Registry's backward compatibility check passes.

## Alternatives not chosen

- Full payload, not expanded (JSON text inside Avro): stable, but types are only enforced
  downstream.
- Full payload, expanded: many schema versions; every consumer must handle each shape.
- Capture `berka.trans` directly for replayed rows: two event shapes on two streams, and
  API transfers would be published twice.