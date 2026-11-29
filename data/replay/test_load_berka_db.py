import os
from collections.abc import Iterable
from pathlib import Path

import psycopg
import pytest
from load_berka import connect, load_all

FIXTURES = Path(__file__).parent / "fixtures"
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
