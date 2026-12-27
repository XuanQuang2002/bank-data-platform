# 0023: PaySim copied N times for the Phase 8 benchmarks

Status: Accepted (Issue #45)

## Context

Phase 8 needs 50-100M transactions to show tuning effects that do not appear on Berka (about
1M rows). The Kaggle PaySim file has 6,362,620 rows covering 743 hours (one month). We need more
rows that still look like PaySim: the same types, amounts and fraud rate, with ids and accounts
that stay unique when the data grows.

## Decision

1. `src/batch/load_paysim.py` reads the CSV once with an explicit schema and cross-joins it with
   `spark.range(N)`; `--copies` sets N. 8 copies give 50.9M rows, 16 give about 100M.
2. Copy `k` is a later month: `step + k * 743`, and `event_time` is `2026-01-01 00:00 UTC` plus
   `step` hours, so the copies follow each other with no gap or overlap.
3. Copy `k` has its own customers: account names get a `_k` suffix (`C1231006815_3`).
4. `trans_id = k * 1_000_000_000_000 + monotonically_increasing_id()`. The second part is below
   10^12 for up to about 116 input partitions, so two copies never share an id.
5. The job overwrites `s3a://lakehouse/bronze/paysim` as one Delta table, registered as
   `bronze.paysim`, with no partitioning, so #46 measures a plain baseline.

## Consequences

- 8 copies: 50,900,960 rows in 84 s, 8 files, 967 MB on S3, about 4x smaller than the CSV
  ([benchmarks](../benchmarks.md)).
- Re-running with the same `--copies` on the same machine gives the same table.
  `monotonically_increasing_id` depends on the number of input splits, which here follows the
  number of cores, so on another machine the same row can get a different `trans_id`.
- The file count also follows the cores (one file per split), not the data.
- Every copy has the same distribution and the same fraud patterns. Fine for performance work,
  but it adds no new behaviour for fraud models.
- The Thrift Server (1 GB heap) runs out of memory on `count(distinct)` over this table, so
  benchmark jobs run with `spark-submit` in `spark-batch`.

## Alternatives not chosen

- Re-running the PaySim simulator for a longer period: closer to new data, but it is a separate
  Java tool outside the stack and takes much longer.
- Generating rows with Faker: easy to scale, but the amounts and fraud would not be realistic.
- Appending one copy per run: a re-run would add duplicates instead of giving the same table.
- `row_number()` for ids: stable on any machine, but it needs a global sort of all rows on one
  task.