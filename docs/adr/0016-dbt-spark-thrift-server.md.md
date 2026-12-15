# 0016: dbt on Spark through the Spark Thrift Server

Status: Accepted (Issue #37)

## Context

Phase 6 builds the warehouse (star schema, SCD2, marts) in dbt. The lake is Delta on
SeaweedFS, with tables registered in Hive Metastore 4.1.0 (ADR 0012). dbt needs an engine
that can read those tables by name and write new Delta tables next to them.

## Decision

1. A `spark-thrift` Compose service runs Spark's `HiveThriftServer2` with `spark-submit` in the
   foreground, on the same image and `spark-defaults.conf` as the jobs. Port 10000.
2. dbt uses `dbt-spark[PyHive]` 1.11.1 with the `thrift` method, `dbt-core` pinned to 1.12.8.
   Models are Delta (`+file_format: delta`) in the `analytics` schema.
3. The project lives in `dbt/`, with `profiles.yml` in the repo: host and port only, user `dbt`,
   anonymous usage stats off.
4. CI runs `dbt parse` (no connection needed).

## Consequences

- Tested in a throwaway prototype first: view, Delta table, incremental `merge` and a `check`
  snapshot all worked, and a second run changed nothing.
- dbt and the batch jobs share one catalog and one storage format; a model is readable from any
  Spark job by name.
- One more JVM runs all the time (about 1.2 GiB).
- No authentication on the Thrift Server: fine on a laptop, not on a shared network.
- Without the pin, pip picks the `dbt-core` 1.13 beta, because dbt-spark's requirement
  allows pre-releases.
- dbt-spark supports `dbt-core` below 2.0, so the project stays on dbt v1.
- A custom `schema:` on a model lands in `<target>_<schema>` (dbt's default naming); a
  `generate_schema_name` macro is needed if a later model uses one.
- Without `user: dbt`, the Thrift connection sends the OS login name, which the metastore
  stores as owner.

## Alternatives not chosen

- dbt-duckdb: simpler and fast, but it reads Delta files directly and bypasses Spark and the
  Hive Metastore.
- dbt-spark `session` method: no extra service, but every dbt run starts its own Spark, and dbt
  needs all the jars and S3 settings locally.
- `start-thriftserver.sh`: daemonizes, so the container would exit at once.