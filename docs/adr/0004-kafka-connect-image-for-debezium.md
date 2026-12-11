# 0004: Kafka Connect image for Debezium

Status: Accepted (Issue #21). Heartbeat added in #26, see [incident 0001](../incidents/0001-debezium-slot-wal-retention.md).

## Context

Debezium runs inside Kafka Connect and must write Avro, with schemas in Schema Registry
(Confluent 8.4.1, see #20). Since Debezium 2.0 its own images no longer include
Confluent's Avro converter.

## Decision

1. Use `confluentinc/cp-kafka-connect:8.4.1`, which already includes the Avro converter,
   and add the Debezium Postgres connector 3.7.1.Final (built against Kafka 4.3) as one
   plugin tarball (`Dockerfile.connect`).
2. The tarball is downloaded with a pinned SHA-256 checksum, so a changed or tampered
   file fails the build.
3. Postgres runs with `wal_level=logical`; Debezium reads the WAL through a replication slot.

## Consequences

- Kafka, Schema Registry and Connect share one version (8.4.1); one upgrade path.
- Upgrading Debezium means changing the version and checksum in `Dockerfile.connect`.
- A replication slot makes Postgres keep WAL until Debezium has read it. If Connect is
  down for long, WAL grows until the disk is full. Production would monitor slot lag
  (`pg_replication_slots`) and cap it with `max_slot_wal_keep_size`.
- Debezium connects as the existing database user (a superuser in the official image).
  Production would use a dedicated user with only `REPLICATION` and `SELECT` on `outbox`.

## Alternatives not chosen

- `quay.io/debezium/connect` plus the Avro converter: about eight Confluent jars to add by
  hand, at matching versions, and a second version family to keep compatible.
- Debezium Server (no Kafka Connect): simpler to run, but loses Connect's REST API,
  offset management and the Schema Registry integration used here.