import uuid
from decimal import Decimal

import psycopg
import pytest

from account_consumer.account_consumer_main import apply_event

TOTALS_SQL = """
select event_count, net_amount from consumer.account_totals where account_id = %s
"""


def clear_tables(conn: psycopg.Connection) -> None:
    conn.execute("truncate consumer.processed_events, consumer.account_totals")


def new_id() -> str:
    return str(uuid.uuid4())


def totals(conn: psycopg.Connection, account_id: int) -> tuple | None:
    return conn.execute(TOTALS_SQL, (account_id,)).fetchone()


def test_same_event_twice_counts_once(conn: psycopg.Connection) -> None:
    clear_tables(conn)
    event_id = new_id()
    event = {"account_id": 1, "type": "PRIJEM", "amount": "100.00"}

    first = apply_event(conn, event_id, event)
    second = apply_event(conn, event_id, event)

    assert (first, second) == (True, False)
    assert totals(conn, 1) == (1, Decimal("100.00"))


def test_credits_add_and_debits_subtract(conn: psycopg.Connection) -> None:
    clear_tables(conn)
    apply_event(conn, new_id(), {"account_id": 1, "type": "PRIJEM", "amount": "100.00"})
    apply_event(conn, new_id(), {"account_id": 1, "type": "VYDAJ", "amount": "30.00"})
    apply_event(conn, new_id(), {"account_id": 1, "type": "VYBER", "amount": "20.00"})

    assert totals(conn, 1) == (3, Decimal("50.00"))


def test_failed_event_is_not_marked_processed(conn: psycopg.Connection) -> None:
    clear_tables(conn)
    event_id = new_id()

    with pytest.raises(ValueError):
        apply_event(conn, event_id, {"account_id": 1, "type": "XYZ", "amount": "1.00"})

    saved = conn.execute(
        "select count(*) from consumer.processed_events where event_id = %s",
        (event_id,),
    ).fetchone()
    assert saved == (0,)
    assert totals(conn, 1) is None
