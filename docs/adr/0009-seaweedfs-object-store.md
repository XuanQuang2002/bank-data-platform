# 0009: SeaweedFS as the lakehouse object store, S3A jars in the Spark image

Status: Accepted (Issue #28)

## Context

The plan used MinIO for S3-compatible storage. In 2026 the MinIO community repository was
archived and is source-only (no maintained images), so it is not a safe base for new work.
Spark also needs the S3A connector (hadoop-aws) to read and write `s3a://` paths, which is
not in the apache/spark image, and hadoop-aws 3.5.0 pulls the 686 MB AWS SDK v2 bundle.

## Decision

1. SeaweedFS 4.57 (`chrislusf/seaweedfs`), one container running `weed server -s3`, S3 API
   on host port 8334, data in the `seaweedfs_data` volume.
2. Keys come from `.env` (`S3_ACCESS_KEY`, `S3_SECRET_KEY`) and are passed as the standard
   `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` to both SeaweedFS (admin user) and Spark.
3. One bucket, `lakehouse`, created once with `weed shell` (`s3.bucket.create`); bronze,
   silver, gold and checkpoints are folders in it.
4. `Dockerfile.spark` adds hadoop-aws 3.5.0, the AWS SDK bundle 2.35.4 and
   analyticsaccelerator-s3 1.3.1 (the versions hadoop-aws 3.5.0 was built with) to the
   Spark image, each pinned by sha256. S3A settings (endpoint, path-style access, region)
   live in `infra/spark/spark-defaults.conf`, so `spark-submit` and `spark-shell` share them.

## Consequences

- A Spark write and read through `s3a://lakehouse/` works, verified in `spark-shell`.
- The Spark image grows by about 0.7 GB; the job jar stays 14 MB.
- Bumping Hadoop in the base image means bumping hadoop-aws and its SDK together.
- SeaweedFS is less known than MinIO; it speaks the S3 API, so moving to AWS S3 or
  another store only changes `spark-defaults.conf` and the keys.
- Plain Parquet on S3 commits by rename (copy + delete), which is slow and not atomic; the
  Delta transaction log (#29) removes that dependency.

## Alternatives not chosen

- MinIO: well known, but the community edition is archived.
- Garage or Ceph RGW: S3-compatible too; Garage needs more setup for keys and buckets, Ceph
  is far too heavy for a laptop. SeaweedFS also already runs in another project of mine.
- AWS S3 itself: real, but costs money and needs cloud credentials to run the demo.
- Putting hadoop-aws and the SDK in the fat jar: 700 MB jar rebuilt on every code change.
- `spark-submit --packages`: downloads 700 MB on every container start.