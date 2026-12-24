from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg

from replay.load_berka import load_all
from replay.replay_trans import replay

FIXTURES = Path(__file__).parents[2] / "fixtures"


def test_replay_writes_one_contract_event_per_row(conn: psycopg.Connection) -> None:
    load_all(conn, FIXTURES)
    conn.execute("truncate berka.outbox")

    count = replay(conn, FIXTURES / "trans.asc", rate=1000)

    sql = """
        select aggregateid, payload
        from berka.outbox
        order by (payload->>'trans_id')::int
    """

    events = conn.execute(sql).fetchall()
    assert count == 3
    assert [key for key, _ in events] == ["1", "1", "2"]
    second = events[1][1]
    assert set(second) == {
        "trans_id",
        "account_id",
        "date",
        "type",
        "amount",
        "balance",
        "created_at",
    }
    assert (second["trans_id"], second["amount"], second["balance"]) == (
        5,
        "3.70",
        "703.70",
    )


def test_backdated_replay_puts_one_row_on_each_day_before_today(
    conn: psycopg.Connection,
) -> None:
    load_all(conn, FIXTURES)
    conn.execute("truncate berka.outbox")

    count = replay(conn, FIXTURES / "trans.asc", rate=1000, days=3, rows_per_day=1)

    sql = """
        select payload->>'date'
        from berka.outbox
        order by (payload->>'trans_id')::int
    """
    dates = [row[0] for row in conn.execute(sql).fetchall()]
    today = datetime.now(UTC).date()
    assert count == 3
    assert dates == [str(today - timedelta(days=n)) for n in (3, 2, 1)]
