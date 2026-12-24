import argparse
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import psycopg

from replay.load_berka import RAW_DIR, connect, read_rows

# One statement inserts the row and its outbox event, so both commit or neither does,
# even in autocommit mode. The event must match the API's contract (docs/adr/0005).
INSERT_SQL = """
    with new_trans as (
        insert into berka.trans
            (account_id, date, type, operation, amount, balance, k_symbol, bank, account,
             created_at)
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
    parser.add_argument(
        "--days", type=int, default=0, help="backdate rows over the N days before today"
    )
    parser.add_argument(
        "--rows-per-day", type=int, default=0, help="rows per backdated day"
    )
    args = parser.parse_args()
    if args.rate <= 0:
        parser.error("--rate must be greater than 0")
    if args.days < 0 or args.rows_per_day < 0:
        parser.error("--days and --rows-per-day must not be negative")
    if (args.days > 0) != (args.rows_per_day > 0):
        parser.error("--days and --rows-per-day must be used together")
    return args


def to_replay_row(
    row: list[str | date | None], created_at: datetime
) -> list[str | date | datetime | None]:
    """Turn an old Berka row into a new transaction created at `created_at`."""
    values = row[1:]
    values[1] = created_at.date()
    return values + [created_at]


def backdated_time(first_day: date, count: int, rows_per_day: int) -> datetime:
    """Simulated clock: row `count` (from 0) is spread evenly, rows_per_day rows a day."""
    start = datetime(first_day.year, first_day.month, first_day.day, tzinfo=UTC)
    return start + timedelta(days=count / rows_per_day)


def wait_seconds(start: float, count: int, rate: float, now: float) -> float:
    """How long to sleep so that `count` rows end exactly at start + count / rate."""
    target = start + count / rate
    return max(0.0, target - now)


def replay(
    conn: psycopg.Connection,
    path: Path,
    rate: float,
    days: int = 0,
    rows_per_day: int = 0,
) -> int:
    """Insert rows as now; with `days`, backdate them over the days before today, then stop."""
    first_day = datetime.now(UTC).date() - timedelta(days=days)
    start = time.monotonic()
    count = 0
    try:
        with conn.cursor() as cursor:
            for row in read_rows(path):
                if days and count == days * rows_per_day:
                    break
                if days:
                    created_at = backdated_time(first_day, count, rows_per_day)
                else:
                    created_at = datetime.now(UTC)
                cursor.execute(INSERT_SQL, to_replay_row(row, created_at))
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
        count = replay(
            conn, RAW_DIR / "trans.asc", args.rate, args.days, args.rows_per_day
        )
    print(f"Replayed {count} transactions.")


if __name__ == "__main__":
    main()
