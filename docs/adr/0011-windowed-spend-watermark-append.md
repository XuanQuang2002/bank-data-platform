# 0011: Windowed spend with a 10-minute watermark and append output

Status: Accepted (Issue #30)

## Context

Risk wants each account's debit spend per 5-minute window. Events can arrive late (replays,
consumer restarts, network delays), so windows must use event time (`created_at`), not the
time Spark sees the event. Spark has to decide how long to wait for late events before a
window is final, and how to write windows to a Delta table that is never updated in place.

## Decision

1. Read the bronze Delta table as a stream, not Kafka. Bronze is the replayable source and
   already has `schema_id`.
2. Decode only schema id 2. The writer schema is fetched once from Schema Registry at startup;
   its record part is the reader schema, because Spark cannot decode a top-level
   `["null", record]` union. Other ids are counted with `observe()` (`skipped_rows`) and skipped.
3. 5-minute tumbling windows per `account_id`, `withWatermark("event_time", "10 minutes")`,
   spend = sum of `VYDAJ` and `VYBER` amounts plus their count (same rule as the Python consumer).
4. Append output mode to `s3a://lakehouse/gold/account_spend_5m`, 30 s trigger.

## Consequences

- Each window is written once, when the watermark (max event time - 10 min) passes its end,
  so the table has no duplicate windows and needs no MERGE (live run: 5,485 windows, equal
  to a batch recompute from bronze, 0 duplicates).
- A window appears at least 15 minutes after it starts. If events stop, the watermark stops
  and the last windows wait until new events arrive.
- Events older than the watermark are dropped (`numRowsDroppedByWatermark`). The watermark
  also lets Spark delete old window state, so state does not grow forever.
- 10 minutes is a trade-off: a longer watermark accepts later events but adds latency and state.

## Alternatives not chosen

- Update output mode: lower latency, but a window is written many times, so Delta would need
  a MERGE or readers would see repeated rows.
- Processing-time windows: no late-event problem, but a replayed or delayed event would land
  in the wrong window.
- Reading Kafka directly: one fewer hop, but a second Kafka consumer and duplicated decoding
  of the header.