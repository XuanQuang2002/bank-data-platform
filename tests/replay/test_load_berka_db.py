import os
from collections.abc import Iterable
from pathlib import Path

import psycopg
import pytest

from replay.load_berka import SET_TRANS_SEQUENCE_SQL, connect, load_all

FIXTURES = Path(__file__).parents[2] / "fixtures"
SCHEMA = Path(__file__).parents[2] / "sql" / "schema.sql"

EXPECTED_COUNTS = {
    "district": 1,
    "account": 2,
    "client": 2,
    "disp": 2,
    "card": 1,
    "loan": 1,
    "permanent_order": 2,
    "trans": 3,
}

pytestmark = pytest.mark.skipif(
    "POSTGRES_USER" not in os.environ, reason="needs Postgres: load .env first"
)


@pytest.fixture
def conn() -> Iterable[psycopg.Connection]:
    connection = connect()
    yield connection
    connection.rollback()
    if connection.execute("select to_regclass('berka.trans')").fetchone()[0]:
        connection.execute(SET_TRANS_SEQUENCE_SQL)
        connection.commit()
    connection.close()


def test_schema_and_load_are_idempotent(conn: psycopg.Connection) -> None:
    conn.execute(SCHEMA.read_text())
    conn.execute(SCHEMA.read_text())  # schema re-run must not fail

    first = load_all(conn, FIXTURES)
    second = load_all(conn, FIXTURES)

    assert first == second == EXPECTED_COUNTS
    for table, expected in EXPECTED_COUNTS.items():
        count = conn.execute(f"select count(*) from berka.{table}").fetchone()[0]
        assert count == expected, f"{table} has duplicates or missing rows"


def test_new_trans_gets_next_id_and_created_at(conn: psycopg.Connection) -> None:
    conn.execute(SCHEMA.read_text())
    load_all(conn, FIXTURES)

    trans_id, created_at = conn.execute(
        "insert into berka.trans (account_id, date, type, amount, balance) "
        "values (1, current_date, 'PRIJEM', 1.00, 1.00) "
        "returning trans_id, created_at"
    ).fetchone()

    assert trans_id == 4  # fixture max is 3, so the sequence continues at 4
    assert created_at is not None
