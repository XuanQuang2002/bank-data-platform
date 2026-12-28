# 0024: Benchmark method: self-timed job, REST metrics, median of 3

Status: Accepted (Issue #46)

## Context

Phase 8 changes one setting at a time and compares the result with a baseline. That only works
if every run is measured the same way and one noisy run cannot decide the result. The benchmark
job also has to be heavy enough to show the effect of tuning on about 51M rows.

## Decision

1. The benchmark job is `paysim_account_daily.py`: drop zero amounts, left-join a merchant
   dimension, aggregate per account, day and category. The dimension has one row per real
   PaySim merchant (17.2M rows, 121 MB) with a category from `hash()`, so the join is a real
   shuffle join and the output is the same on every run.
2. The dimension is built once by its own job, so the benchmark times only the join.
3. The job times itself from the first read to the Delta commit, leaving out JVM and container
   start-up.
4. At the end it reads `/api/v1/applications/<id>/stages` from its own Spark UI and sums shuffle
   read, shuffle write and memory and disk spill over all stages (standard library only).
5. Each setting runs 3 times with the same command; the median is recorded. A tuning change is a
   `--conf` on the command, not a code change.

## Consequences

- Baseline: 97.8 s median, 3.88 GB shuffle, 20.88 GB memory spill and 5.08 GB disk spill
  ([benchmarks](../benchmarks.md)).
- Runs 2 and 3 were within 1 s of each other; run 1 was about 20 s slower, likely cold caches,
  and the median ignores it.
- The metrics exist only while the job runs; they are printed and copied into the docs, not
  stored.
- The Thrift Server (1 GB heap) cannot run heavy queries on these tables, so all benchmark work
  uses `spark-submit`.

## Alternatives not chosen

- `time` around `docker compose run`: includes about 15 s of fixed start-up that hides small
  changes.
- Event log plus a Spark History Server: keeps every run, but adds a service the project does
  not need yet.
- A small generated dimension (10,000 merchants): Spark would broadcast it by default, leaving
  nothing for the broadcast-join step in #47.
- One run per setting: the 20 s spread in the baseline shows it could pick the wrong winner.