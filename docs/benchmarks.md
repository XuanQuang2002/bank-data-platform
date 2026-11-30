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

COPY streams many rows in one statement and commits once, so it is far faster than
the replayer, which commits every row on purpose to look like real payments.
