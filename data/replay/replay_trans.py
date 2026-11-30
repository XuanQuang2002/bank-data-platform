from datetime import date
from pathlib import Path

import psycopg
from load_berka import RAW_DIR, connect, read_rows

INSERT_SQL = """
    insert into berka.trans
        (account_id, date, type, operation, amount, balance, k_symbol, bank, account)
    values (%s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def to_replay_row(row: list[str | date | None], today: date) -> list[str | date | None]:
    values = row[1:]
    values[1] = today
    return values


def replay(conn: psycopg.Connection, path: Path) -> int:
    count = 0
    with conn.cursor() as cursor:
        for row in read_rows(path):
            cursor.execute(INSERT_SQL, to_replay_row(row, date.today()))
            count += 1
    return count


def main() -> None:
    with connect() as conn:
        conn.autocommit = True
        count = replay(conn, RAW_DIR / "trans.asc")
    print(f"Replayed {count} transactions.")


if __name__ == "__main__":
    main()
