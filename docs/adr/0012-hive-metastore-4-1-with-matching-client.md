# 0012: Hive Metastore 4.1.0 with the matching 4.1.0 client in Spark

Status: Accepted (Issue #34)

## Context

Jobs and later dbt should use table names (`silver.transactions`) instead of `s3a://` paths,
and the names must survive container restarts. Spark 4.2.1 supports Hive Metastore versions
2.0.0 to 2.3.10, 3.0.0 to 3.1.3 and 4.0.0 to 4.1.0 (`spark.sql.hive.metastore.version`), but its
built-in client is Hive 2.3.10. The newest metastore image is 4.2.1, which Spark does not list.

## Decision

1. Run `apache/hive:standalone-metastore-4.1.0`, the newest version Spark 4.2.1 supports, in
   Compose. Its schema lives in a separate `metastore` database in the existing Postgres, owned
   by a `hive` login that cannot read `core_banking`.
2. Spark loads the Hive 4.1.0 client: `spark.sql.hive.metastore.version 4.1.0` and
   `jars path`, with the jars copied into the Spark image from `apache/hive:4.1.0`.
3. Lakehouse tables are external Delta tables (`create table if not exists ... using delta
   location 's3a://...'`) in `bronze`, `silver` and `gold`; the warehouse is
   `s3a://lakehouse/warehouse`. Jobs keep writing by path.

## Consequences

- Tested in a throwaway prototype: the built-in 2.3.10 client fails against Hive 4
  (`Invalid method name: 'get_table'`); the 4.1.0 client registers and reads the tables.
- The metastore creates database folders itself, so it needs S3A: `HADOOP_OPTIONAL_TOOLS=hadoop-aws`
  and a `core-site.xml` copied into `/opt/hive/conf` (the image's `HIVE_CUSTOM_CONF_DIR` option
  needs `find`, which the image does not have). The Postgres JDBC driver is added in
  `Dockerfile.metastore`, pinned by checksum.
- The image runs `schematool -initOrUpgradeSchema` on every start, so restarts are safe. After
  `docker compose down` and `up -d`, all 4 tables were still registered.
- The Spark image grows from 2.77 GB to 3.67 GB, because Hive's `lib` folder has more than the
  client needs. Picking single jars would be smaller but fragile.
- The metastore runs Java 17 (from its image), while Spark runs Java 21; they only talk over Thrift.
- The metastore DB password is passed in `SERVICE_OPTS`, so it is visible in `ps` inside the
  container. Acceptable locally; on Kubernetes it would come from a Secret.
- Dropping a table removes only the name; the Delta files on S3 stay.

## Alternatives not chosen

- Hive Metastore 3.1.3, which the built-in 2.3.10 client can talk to: no extra jars, but an old
  Java 8 release.
- `spark.sql.hive.metastore.jars maven`: works, but downloads 279 jars (385 MB) at runtime,
  about 5 minutes, and needs network access.
- Unity Catalog or a REST catalog: newer, but Hive Metastore is what Spark and dbt-spark
  support out of the box and what the JD names (Hadoop ecosystem).