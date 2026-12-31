# 0025: Tuning kept: AQE with 16 MB partitions, compaction as its own step

Status: Accepted (Issue #47)

## Context

The #46 benchmark job (ADR 0024) spilled about 5x its shuffle size at 50.9M rows. Phase 8 tried
one change at a time, 3 runs each: partition size, AQE off, broadcast join and compaction
([benchmarks](../benchmarks.md)). Salting moved to #48, where there is a skewed key.

## Decision

1. Keep AQE on and set `spark.sql.adaptive.advisoryPartitionSizeInBytes=16m` for heavy shuffle
   jobs on this machine (8 cores, 2g driver). It is a `--conf` on the job, not a code change.
2. Do not broadcast the merchant dimension: keep the sort-merge join.
3. Compact with `OPTIMIZE` as a separate step after a write that leaves many small files, not
   inside the job.
4. Vacuum benchmark output tables after each set of runs, and allow SeaweedFS 20 volumes of
   1 GB (`-volume.max=20`).

## Consequences

- At 101.8M rows the job takes 173.0 s instead of 202.1 s (-14.4%), and spills 15 GB instead
  of 41 GB in memory. At 50.9M the same change was within the noise (-2.6%).
- The job writes 200 files instead of 50, and 22% more bytes; `OPTIMIZE` brings them to 2 files
  in about 70 s, and a full-table read was 26% faster after compaction at 50M.
- AQE stays on, so its skew-join handling is there for #48.
- 16m is tuned for this machine and data size. Spill came back at 100M (15 GB), so a larger
  input would need a smaller size or more memory.

## Alternatives not chosen

- AQE off: fastest at 50M (90.4 s, -7.6%), but it gives up skew-join handling and runtime
  partition merging for every job.
- A larger partition size (256m): 13% slower, fewer cores busy.
- Broadcasting the 17.2M-row dimension: `OutOfMemoryError` on a 2g driver; the in-memory hash
  table is many times the 121 MB on disk.
- `OPTIMIZE` inside the job: it would add about 70 s to every run, also when nobody reads the
  table before the next overwrite.