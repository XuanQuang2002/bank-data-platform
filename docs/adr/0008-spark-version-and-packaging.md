# 0008: Spark 4.2.1 on Java 21, shipped as a slim fat jar

Status: Accepted (Issue #27)

## Context

Phase 4 needs Spark Structured Streaming in Scala, reading Kafka and (from #29) writing
Delta Lake. The newest Spark is 4.3.0, but the newest Delta Lake (4.4.1) only supports
Spark 4.0 to 4.2. Spark 4 is Scala 2.13 only and supports Java 17, 21 and 25. Homebrew's
sbt installs its own Java 27, which Spark 4.2.1 cannot start on.

## Decision

1. Spark 4.2.1 and Scala 2.13.18 (the exact Scala version Spark 4.2.1 is built with),
   sbt 1.13.2 pinned in `project/build.properties`.
2. Java 21 everywhere: `JAVA_HOME` on the Mac, Temurin 21 in CI, and the
   `apache/spark:4.2.1-scala2.13-java21-ubuntu` image.
3. The job is a fat jar (sbt-assembly) run with `spark-submit --master local[*]` in a
   Compose service. Spark, Hadoop and the Scala library are left out of the jar because
   the image already has them; only our code and the Kafka connector go in (14 MB
   instead of 68 MB).
4. Transforms are plain `DataFrame => DataFrame` functions, unit tested with a local
   SparkSession in a forked JVM, so tests need no Kafka.

## Consequences

- We are one minor version behind the newest Spark until Delta supports 4.3.
- The jar and the image must agree on Spark, Scala and Hadoop versions; bumping Spark
  means bumping the image tag and `build.sbt` together.
- Tests need the `--add-opens` JVM flags from Spark's own build, listed in `build.sbt`.
- The jar is mounted from `target/`, so it must be rebuilt with `sbt assembly` and the
  container restarted after a code change.

## Alternatives not chosen

- Spark 4.3.0: newest, but no Delta Lake release supports it yet.
- Iceberg instead of Delta: its newest Spark runtime is 4.1, older than Delta's.
- `spark-submit --packages` instead of a fat jar: downloads the connector at every
  start, so it needs network access at runtime and starts slower.
- PySpark: one language for the whole repo, but the JD and the plan ask for Scala
  streaming jobs.