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
