# 0010: Delta Lake instead of Iceberg for the lakehouse tables

Status: Accepted (Issue #29)

## Context

Bronze needs a table format on S3 (SeaweedFS) that a Spark stream can write exactly once
and that later layers can MERGE into (Phase 5). Plain Parquet commits by rename, which is
slow and not atomic on object storage, and has no transaction log for idempotent writes.
The candidates were Delta Lake and Apache Iceberg. On 2026-12-11 the newest Delta (4.4.1)
supported Spark 4.0 to 4.2 and the newest Iceberg Spark runtime (1.12.0) only Spark 4.1.

## Decision

1. Delta Lake 4.4.1 (`delta-spark_4.2_2.13` and `delta-storage`) on Spark 4.2.1. Only these
   two jars are needed (tested); they are baked into the Spark image, sha256-pinned, and the
   Delta SQL extension and catalog are set in `spark-defaults.conf`.
2. Tables are addressed by path (`s3a://lakehouse/bronze/account_events`); no metastore yet
   (Hive Metastore comes in Phase 5).
3. Bronze is written by a Structured Streaming job with its checkpoint on S3, so exactly-once
   comes from Kafka offsets in the checkpoint plus Delta's record of `(queryId, batchId)`.

## Consequences

- A restart while events were flowing left 130,722 rows for 130,722 messages, with no gap
  and no duplicate (Issue #29).
- One Delta commit per non-empty 10 s batch; empty batches write nothing.
- Delta 4.5.0 (2026-12-12) adds Spark 4.3 support and turns on S3 conditional writes
  (put-if-absent) automatically on Hadoop 3.4.2+. We stay on 4.4.1 until SeaweedFS support
  for conditional writes is checked; with one writer per table the default single-driver
  log store is safe.
- Many small commits over time mean many small files; compaction (`OPTIMIZE`) is a Phase 8
  tuning topic.

## Alternatives not chosen

- Iceberg: strong multi-engine support, but its newest Spark runtime is 4.1, so it would
  force an older Spark than Delta needs.
- Plain Parquet: no atomic commits, no idempotent streaming sink, no MERGE.
- Delta 4.5.0: newest, but one day old and its automatic S3 conditional writes are untested
  against SeaweedFS.