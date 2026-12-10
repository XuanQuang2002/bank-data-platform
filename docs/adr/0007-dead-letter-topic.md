# 0007: Dead-letter topic for poison messages only

Status: Accepted (Issue #24)

## Context

When the consumer cannot process a message, it never commits that offset. After a restart
it reads the same message, fails again, and every good message behind it waits forever
(a poison message). But not every failure is the message's fault: if Postgres or Schema
Registry is down, every message fails, and the right answer is to stop and retry later.

## Decision

1. Only errors caused by the message itself are dead-lettered: `SerializationError`
   (not valid Avro), `KeyError` (missing `id` header or field), `ValueError` (unknown
   transaction type), `TypeError` (empty value), `InvalidOperation` (bad amount).
2. Any other error (database, Kafka, Schema Registry, including an unknown schema id,
   which raises the same exception as a registry outage) crashes the consumer without
   committing, so a restart retries the message.
3. A poison message is copied unchanged (key, value bytes, headers) to
   `outbox.event.account.dlq`, plus the headers `error`, `source_partition` and
   `source_offset`.
4. The DLQ write is flushed and its delivery checked before the offset is committed, so a
   crash in between gives at most a duplicate in the DLQ, never a lost message.
5. A dead-lettered event id is not saved in `consumer.processed_events`, so the message
   can be fixed and replayed to the main topic later.

## Consequences

- One bad message no longer stops the pipeline; a test and a live demo prove it.
- An outage stops the consumer instead of emptying the topic into the DLQ.
- `KeyError`, `ValueError` and `TypeError` are broad: a bug in our own code that raises
  one would dead-letter good messages. Nothing is lost, since they can be replayed from
  the DLQ, but the DLQ needs watching (an alert on its size comes with Grafana, Phase 9).
- No automatic retry or replay tool yet; replaying is a manual console command for now.

## Alternatives not chosen

- Catch every exception: simpler, but a database outage would dead-letter everything.
- Retry a few times before dead-lettering: helps with brief glitches, but adds delay and
  state; crashing and restarting already retries transient errors.
- A quarantine table in Postgres: easy to query, but it fails exactly when the database
  is the problem, and the raw bytes are easier to replay from a Kafka topic.