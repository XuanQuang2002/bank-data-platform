# 0014: Own Spark image on Ubuntu 24.04 with Python 3.12

Status: Accepted (Issue #33). Replaces the image part of ADR 0008.

## Context

The gold job is PySpark, so the Spark image needs Python. The project uses Python 3.12
everywhere (API, consumer, tests, CI). The official `apache/spark:4.2.1-scala2.13-java21-ubuntu`
image is Ubuntu 22.04 with no Python; Ubuntu 22.04's own Python is 3.10. PySpark needs the
driver and the workers on the same Python version, and code tested on 3.12 should run on 3.12.

## Decision

1. Multi-stage `Dockerfile.spark`: Spark comes from the official image
   (`COPY --from=spark /opt/spark`), and the final image is `eclipse-temurin:21-jre-noble`
   (Ubuntu 24.04, Java 21), where `apt install python3` gives Python 3.12.
2. Keep what the official image sets up for Spark's scripts: user `spark` (uid 185), its
   `entrypoint.sh` and `decom.sh`, and the packages `bash tini procps gosu libnss-wrapper`.
3. One image for all Spark services (`image: bank-data-platform-spark` in the `x-spark` anchor).

## Consequences

- Driver and workers run Python 3.12.3, the same minor version as local tests and CI.
- Spark itself is still the official, GPG-verified build; we only change the OS under it.
- Before the Hive client jars (ADR 0012), the image was 2.77 GB, smaller than the official
  image with Python (3.02 GB).
- We now own the base image: OS security updates come from rebuilding on a newer
  `eclipse-temurin:21-jre-noble`, and a Spark upgrade means checking the official image's
  Dockerfile for new setup steps.

## Alternatives not chosen

- The official image with Python (Ubuntu 22.04): Python 3.10, a different version from the
  rest of the project.
- Python 3.12 from a PPA or built from source on Ubuntu 22.04: more steps, and a second
  Python next to the system one.
- Installing Spark from the Apache download on Ubuntu 24.04: we would have to check the
  download's signature ourselves; copying from the official image reuses that check.