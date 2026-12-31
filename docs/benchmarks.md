# Benchmarks

Measured on a MacBook Pro (Apple M3 Pro, 18 GB RAM), Postgres 16 in Docker Desktop.

## Berka loader (Issue #3)

| Rows      | Time  | Rows/sec | Method                             |
| --------- | ----- | -------- | ---------------------------------- |
| 1,079,680 | 7.0 s | ~154,000 | TRUNCATE + COPY in one transaction |

## Transaction replayer (Issue #4)

| `--rate` | Duration | Measured rows/sec | Notes                                  |
| -------- | -------- | ----------------- | -------------------------------------- |
| 100      | 60 s     | 100.0             | Default; target met                    |
| 100000   | 20 s     | 2972.7            | Ceiling: one INSERT and commit per row |
| 100000   | 20 s     | 2506.3            | With outbox event (#22): two rows per commit, Debezium reading the WAL |

COPY streams many rows in one statement and commits once, so it is far faster than
the replayer, which commits every row on purpose to look like real payments.

Since #22 each row also writes its outbox event in the same statement (a data-modifying CTE),
so the ceiling includes that second insert and the extra WAL Debezium reads.

## Account transactions query (Issue #15)

`where account_id = 2378 order by date desc, trans_id desc limit 20` on 2,112,640 rows
(account 2378 has 870 of them). Execution time is the warm run of three `explain analyze`
runs; API response is `curl` against `/accounts/2378/transactions`.

| Index                                    | Plan                                  | Execution time | API response |
| ---------------------------------------- | ------------------------------------- | -------------- | ------------ |
| None (primary key only)                  | Parallel Seq Scan + top-N heapsort    | 25 ms          | ~35 ms       |
| `(account_id, date desc, trans_id desc)` | Index Scan, no sort, stops at 20 rows | 0.015 ms       | ~6 ms        |

The index matches both the filter and the sort, so Postgres reads only the first 20
entries for that account instead of scanning and sorting the whole table. The query
became about 1,600x faster; the API now spends most of its ~6 ms opening a new database
connection per request, not running the query.

## Account consumer (Issues #23, #25)

One database commit and one synchronous offset commit per message.

| Run                               | Events  | Time   | Events/sec | Notes                                     |
| --------------------------------- | ------- | ------ | ---------- | ----------------------------------------- |
| Whole topic, consumer on the Mac  | 106,132 | ~123 s | ~860       | Through `localhost:9092`, first run (#23) |
| Catch-up after a crash, in Docker | 1,160   | 0.58 s | ~2,000     | Container on the Docker network (#25)     |

Crash recovery (#25): peak lag 1,160 events; nothing was applied for 45.0 s after the
restart, which is Kafka's default `session.timeout.ms`. Details in
[consumer-crash-test.md](consumer-crash-test.md).


## Bronze ingestion, Kafka to Delta on SeaweedFS (Issue #29)

Spark 4.2.1 in `local[*]` mode in one container, 10 s trigger, numbers from Spark's
streaming progress log.

| Run                              | Rows    | Batch time | Rows/sec | Notes                                    |
| -------------------------------- | ------- | ---------- | -------- | ---------------------------------------- |
| First start, whole topic         | 127,069 | 4.6 s      | ~27,500  | One micro-batch, one Delta commit        |
| Steady state, replayer at 20/s   | ~200    | ~1.1 s     | -        | Fixed cost per Delta commit on S3        |
| First batch after a restart      | 193     | 5.8 s      | -        | JVM warm-up and reading the Delta log    |

A batch is ingested in bulk, so copying the whole topic took 4.6 s, against ~123 s for the
per-message Python consumer (#23). The steady-state cost is mostly the fixed ~1 s of a
Delta commit, which is why the trigger is 10 s instead of "as fast as possible".

## Account spend, bronze Delta to 5-minute windows (Issue #30)

Spark 4.2.1 in `local[*]` mode in one container, 30 s trigger, replayer at 10/s.

| Run                         | Rows    | Batch time | Notes                                         |
| --------------------------- | ------- | ---------- | --------------------------------------------- |
| First start, whole bronze   | 130,722 | 14.8 s     | 5 rows skipped (4 v1 + 1 poison), 4,652 state rows |
| Steady state                | ~300    | ~5 s       | Includes state store write and a Delta commit |

The steady-state batch is slower than bronze (~1.1 s) because each batch also saves the window
state to the checkpoint on S3. The job uses about 1.6 GiB of memory with a 1 GB driver.

## Streaming restart after SIGKILL (Issue #31)

Both jobs killed for 2 min 50 s while the replayer ran at 10/s (~1,700 events waiting).

| Job   | Batch after restart | Rows  | Batch time | Rows/sec |
| ----- | ------------------- | ----- | ---------- | -------- |
| Bronze | first               | 1,780 | 10.2 s     | ~175     |
| Spend  | first               | 305   | 16.1 s     | -        |
| Spend  | second              | 1,912 | 3.8 s      | ~500     |

The first spend batch is slow because the JVM warms up and the window state is reloaded
from the checkpoint on S3. Both jobs were back to normal batch times within 30 s.


## Batch re-runs, silver and gold for one day (Issue #35)

Spark 4.2.1 in `local[*]` mode in one container, day 2026-12-14. Wall time is the whole
`docker compose run`, including about 5 s of Spark startup.

| Job | Run | Rows read | Rows written | Wall time | Rows/sec |
| --- | --- | --------- | ------------ | --------- | -------- |
| Silver | first run (#32) | ~70,000 bronze | 68,138 | MERGE 17.0 s | ~4,000 |
| Silver | re-run | ~104,000 bronze | 0 (no commit) | 21 s (MERGE 13 s) | ~5,000 |
| Gold | run 1 | 68,138 silver | 1,166 | 13 s | ~5,200 |
| Gold | run 2 | 68,138 silver | 1,166 | 14 s | ~4,900 |

The silver re-run reads more bronze than the first run, because bronze now also holds the
next day's events and the job reads everything since `--date`. Gold reads only one silver
partition (`event_date` filter), so its input stays 68,138 rows.


## Backfill of one week (Issue #43)

`airflow backfill create` for 2026-12-17 to 2026-12-23, one run at a time, 2,000 transactions
per day. Each run is the whole DAG; every job starts its own container.

| Backfill | Runs | Wall time | Per run |
| -------- | ---- | --------- | ------- |
| 1 (first) | 7 | 747 s (12.5 min) | 96-126 s |
| 2 (re-run) | 7 | 733 s (12.2 min) | 92-112 s |

Average task time in backfill 2:

| Task | Average | Range |
| ---- | ------- | ----- |
| `wait_for_day` | 1 s | 0-3 s |
| `gold` | 15 s | 13-17 s |
| `reference_tables` | 21 s | 18-30 s |
| `silver` | 22 s | 20-24 s |
| `dbt_build` | 44 s | 35-69 s |

dbt is the slowest task: it rebuilds all 53 nodes (models, the snapshot and tests) through the
Thrift Server for each day. The data is small (2,000 rows a day), so fixed costs such as
container and JVM start-up are likely most of each task's time; this was not measured.

## PaySim at 50M rows (Issue #45)

`load_paysim.py --copies 8`: the Kaggle PaySim CSV (6,362,620 rows, 494 MB) read once and
copied 8 times, each copy a later month with its own accounts and ids. One run with
`spark-submit --master 'local[*]' --driver-memory 2g` on 8 cores.

| Copies | Rows | Wall time | Files | Size on S3 |
| ------ | ---- | --------- | ----- | ---------- |
| 8 | 50,900,960 | 84 s | 8 | 967 MB (922 MiB) |

The Delta table is about 4x smaller than 8 copies of the CSV (3.95 GB). There is one file
per input split, and Spark makes about one split per core here, so the file count depends on
the machine. The table is not partitioned; this is the baseline for #46 and #47.

## Baseline: PaySim account daily (Issue #46)

`paysim_account_daily.py` reads `bronze.paysim` (50.9M rows), drops zero amounts, left-joins
`silver.paysim_merchant` (17.2M merchants, 121 MB) and aggregates per account, day and
category into `gold.paysim_account_daily` (50,899,869 rows, 25 files, 736 MB). Run with
`spark-submit --master 'local[*]' --driver-memory 2g` on 8 cores, Spark 4.2 defaults (AQE on,
200 shuffle partitions, 10 MB broadcast threshold). The job times itself from the first read to
the Delta commit and sums shuffle and spill over all stages from the Spark REST API.

| Run | Time | Shuffle read | Shuffle write | Memory spilled | Disk spilled |
| --- | ---- | ------------ | ------------- | -------------- | ------------ |
| 1 | 117.7 s | 3.88 GB | 3.88 GB | 20.93 GB | 5.08 GB |
| 2 | 96.9 s | 3.88 GB | 3.88 GB | 20.68 GB | 5.08 GB |
| 3 | 97.8 s | 3.88 GB | 3.88 GB | 20.88 GB | 5.13 GB |
| **Median** | **97.8 s** | **3.88 GB** | **3.88 GB** | **20.88 GB** | **5.08 GB** |

The job spills about 5x its shuffle size, so tasks run short of memory: this is the main target
for #47. Run 1 was about 20 s slower than the others, likely because of cold caches; this was
not measured. Every run writes the same rows, but the file size changes by about 0.01%,
because row order inside a file is not fixed and compression depends on it.


## Tuning experiments (Issue #47)

One change at a time against the #46 baseline, 3 runs each, median shown. Same job, same
command; each change is one `--conf`. Single runs vary from about 70 s to 118 s at 50M because
Kafka, the streaming jobs and Airflow run alongside, so differences under about 5% are noise.

### At 50.9M rows

| Change | Median | vs baseline | Memory / disk spill | Files | Reason |
| ------ | ------ | ----------- | ------------------- | ----- | ------ |
| Baseline (AQE on, 64m advisory) | 97.8 s | | 20.88 / 5.08 GB | 25 | AQE merges the shuffle into 25 partitions of about 155 MB, which spill |
| `advisoryPartitionSizeInBytes=16m` | 95.3 s | -2.6% | 0 / 0 GB | 100 | No spill, but spill on a local SSD was cheap; output 22% bigger |
| `advisoryPartitionSizeInBytes=256m` | 110.4 s | +13% | 19.63 / 4.88 GB | 9 | Fewer, bigger tasks keep fewer of the 8 cores busy |
| `adaptive.enabled=false` | 90.4 s | -7.6% | 0 / 0 GB | 200 | Fixed 200 small partitions: no spill, all cores busy |
| `autoBroadcastJoinThreshold=256m` | fails | | | | OutOfMemoryError building the 17.2M-row hash table on a 2g driver |

Compaction, on the 200-file output of the AQE-off run:

| Layout | Read query median | Notes |
| ------ | ----------------- | ----- |
| 200 files of 4.5 MB | 11.5 s | `group by category` over the whole table, spark-sql `Time taken` |
| After `OPTIMIZE`: 1 file of 900 MB | 8.5 s (-26%) | `OPTIMIZE` took 47 s; same rows, same size |

### At 101.8M rows (16 copies), settings kept

| Setting | Median | vs baseline | Memory / disk spill | Files |
| ------- | ------ | ----------- | ------------------- | ----- |
| Baseline (defaults) | 202.1 s | | 40.78 / 10.26 GB | 50 |
| Kept: AQE on, `advisoryPartitionSizeInBytes=16m` | 173.0 s | -14.4% | 15.44 / 2.01 GB | 200 |
| Then `OPTIMIZE` | about 70 s | | | 200 -> 2 |

The gain from smaller partitions grows with the data: -2.6% at 50M, -14.4% at 100M, because
spill grows faster than the input. The baseline takes 2.07x as long for 2x the rows; the kept
setting 1.82x. The `OPTIMIZE` time is from the Delta commit times minus container start-up.
