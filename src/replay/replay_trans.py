import argparse
import time
from datetime import date
from pathlib import Path

import psycopg

from replay.load_berka import RAW_DIR, connect, read_rows

# One statement inserts the row and its outbox event, so both commit or neither does,
# even in autocommit mode. The event must match the API's contract (docs/adr/0005).
INSERT_SQL = """
    with new_trans as (
        insert into berka.trans
            (account_id, date, type, operation, amount, balance, k_symbol, bank, account)
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        returning trans_id, account_id, date, type, amount, balance, created_at
    )
    insert into berka.outbox (aggregatetype, aggregateid, type, payload)
    select
        'account',
        account_id::text,
        'TransactionPosted',
        jsonb_build_object(
            'trans_id', trans_id,
            'account_id', account_id,
            'date', date,
            'type', type,
            'amount', amount::text,
            'balance', balance::text,
            'created_at', created_at
        )
    from new_trans
"""

PROGRESS_EVERY = 1000


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Replay Berka transactions as now.")
    parser.add_argument("--rate", type=float, default=100, help="rows per second")
    args = parser.parse_args()
    if args.rate <= 0:
        parser.error("--rate must be greater than 0")
    return args


def to_replay_row(row: list[str | date | None], today: date) -> list[str | date | None]:
    """Turn an old Berka row into a new transaction that happens today."""
    values = row[1:]
    values[1] = today
    return values


def wait_seconds(start: float, count: int, rate: float, now: float) -> float:
    """How long to sleep so that `count` rows end exactly at start + count / rate."""
    target = start + count / rate
    return max(0.0, target - now)


def replay(conn: psycopg.Connection, path: Path, rate: float) -> int:
    start = time.monotonic()
    count = 0
    try:
        with conn.cursor() as cursor:
            for row in read_rows(path):
                cursor.execute(INSERT_SQL, to_replay_row(row, date.today()))
                count += 1
                time.sleep(wait_seconds(start, count, rate, time.monotonic()))
                if count % PROGRESS_EVERY == 0:
                    elapsed = time.monotonic() - start
                    print(f"{count} rows, {count / elapsed:.1f} rows/sec")
    except KeyboardInterrupt:
        print("Stopped by user")
    return count


def main() -> None:
    args = parse_args()
    with connect() as conn:
        conn.autocommit = True
        count = replay(conn, RAW_DIR / "trans.asc", args.rate)
    print(f"Replayed {count} transactions.")


if __name__ == "__main__":
    main()
