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
