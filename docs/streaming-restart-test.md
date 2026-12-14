# Streaming restart and late-event test (Issue #31)

Phase 4 goal: a restart resumes from the checkpoint, and late events are handled.

## Kill test

### Method

1. Run the replayer at 10 events/s, with `spark-streaming` (bronze) and `spark-spend`
   (5-minute windows) running in Docker Compose.
2. `docker compose kill spark-streaming spark-spend` (SIGKILL: no cleanup, no clean shutdown).
   The replayer keeps writing.
3. Wait, then `docker compose start spark-streaming spark-spend`.
4. Check bronze: COUNT = DISTINCT (partition, offset), and each partition has offsets 0..max
   with no gap. Check gold: equal to a batch recompute from bronze (same `decode` and
   `spendPerWindow`), with no duplicate window.

### Result (2026-12-14)

| Measure | Value |
|---|---|
| Downtime | 06:27:21 to 06:30:11 UTC (2 min 50 s, ~1,700 events waiting) |
| Resume | bronze "Resuming at batch 407", spend "Resuming at batch 132" |
| Bronze rows | 178,991 = DISTINCT (partition, offset), offsets 0..max in every partition |
| Events per minute, 06:26 to 06:41 | 600 every minute, including the minutes of downtime |
| Gold windows | 12,703 = batch recompute, 0 rows differ, 0 duplicate windows |
| Catch-up | bronze 1 batch (1,780 rows, 10.2 s); spend 2 batches (305 rows in 16.1 s, then 1,912 in 3.8 s) |

### Why it works

- Bronze: Kafka offsets for each batch are written to the checkpoint before the batch runs.
  After a crash, Spark replays the last planned batch with the same offsets, and Delta
  skips the commit if it already has that `(queryId, batchId)`.
- Spend: the same, with Delta table versions as the source offsets. The window state is
  also saved in the checkpoint, so open windows continue where they stopped.

### Not covered

Both kills landed between batches (committed offsets = available offsets in the logs), so
this run did not replay a half-written batch. A bronze batch takes ~1 s of every 10 s.

## Late-event demo

### Method

With the replayer running, insert two `VYDAJ` transactions for account 1 through the
replayer's SQL, with `created_at` set back in time:

| Amount | `created_at` | Age at insert |
|---|---|---|
| 777.77 | 06:42:03 | 5 minutes |
| 888.88 | 06:17:03 | 30 minutes |

### Result

| Event | Watermark when read | Result |
|---|---|---|
| 777.77 | 06:36:49 | Counted: gold window 06:40-06:45 for account 1, `debit_count` 1, `spend` 777.77 |
| 888.88 | 06:36:49 | Dropped: spend batch 167 reports `numRowsDroppedByWatermark: 1`; no gold window |

Both events are in bronze. Only the windowed aggregate drops the 30-minute-old event,
so it can still be reconciled in batch. The 777.77 window was written about 10 minutes
after the insert, when the watermark passed 06:45 (append mode, see ADR 0011).

### Lesson

The first gold check read the live table twice and showed 169 false differences, because
a window was committed between the two reads. Checks against a live table must use one
snapshot (read once and cache, or read a fixed Delta version).