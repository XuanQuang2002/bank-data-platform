"""Kill the consumer mid-stream and prove nothing is lost or duplicated (Issue #25).

Needs the full docker compose stack and POSTGRES_* from .env. Run this file alone:
RUN_CRASH_TEST=1 pytest -s tests/account_consumer/test_consumer_crash.py
"""

import json
import os
import subprocess
import time
import urllib.request
import uuid

import psycopg
import pytest

from replay.load_berka import connect

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_CRASH_TEST") != "1",
    reason="needs the live stack and kills containers; set RUN_CRASH_TEST=1",
)

API_URL = "http://localhost:8000"
RING_SQL = "select account_id from berka.account order by account_id limit 10"
EVENTS_SQL = "select coalesce(sum(event_count), 0) from consumer.account_totals"
# Events written to the outbox but not yet applied by the consumer
LAG_SQL = """
select (select count(*) from berka.outbox) - (select count(*) from consumer.processed_events)
"""
# Accounts whose consumer totals differ from the outbox (the source of truth)
MISMATCH_SQL = """
with expected as (
    select
        aggregateid::integer as account_id,
        count(*) as event_count,
        sum(case when payload->>'type' = 'PRIJEM' then (payload->>'amount')::numeric
                 else -(payload->>'amount')::numeric end) as net_amount
    from berka.outbox
    group by aggregateid
)
select count(*)
from expected
full join consumer.account_totals as actual using (account_id)
where actual.event_count is distinct from expected.event_count
   or actual.net_amount is distinct from expected.net_amount
"""


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True)


def scalar(conn: psycopg.Connection, query: str) -> int:
    return conn.execute(query).fetchone()[0]


def post_transfer(from_id: int, to_id: int) -> None:
    body = {"from_account_id": from_id, "to_account_id": to_id, "amount": "1.00"}
    request = urllib.request.Request(
        f"{API_URL}/transfers",
        data=json.dumps(body).encode(),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Idempotency-Key": str(uuid.uuid4()),
        },
    )
    urllib.request.urlopen(request).close()  # raises on any 4xx/5xx


def send_transfers(ring: list[int], n: int, kill_at: int) -> float:
    start = time.monotonic()
    for i in range(n):
        if i == kill_at:
            compose("kill", "account-consumer")  # SIGKILL: no cleanup, no close()
        post_transfer(ring[i % len(ring)], ring[(i + 1) % len(ring)])
    return time.monotonic() - start


def wait_until_caught_up(conn: psycopg.Connection, baseline: int) -> float:
    start = time.monotonic()
    while scalar(conn, LAG_SQL) > baseline:
        assert time.monotonic() - start < 180, "consumer did not catch up"
        time.sleep(0.5)
    return time.monotonic() - start


def test_consumer_crash_loses_and_duplicates_nothing() -> None:
    n = int(os.environ.get("CRASH_TEST_TRANSFERS", "1000"))
    with connect() as conn:
        conn.autocommit = True
        ring = [row[0] for row in conn.execute(RING_SQL)]
        events_before = scalar(conn, EVENTS_SQL)
        baseline = scalar(conn, LAG_SQL)

        send_seconds = send_transfers(ring, n, kill_at=n // 2)
        time.sleep(5)  # let events pile up while the consumer is dead
        peak_lag = scalar(conn, LAG_SQL) - baseline
        compose("start", "account-consumer")
        catch_up_seconds = wait_until_caught_up(conn, baseline)

        new_events = scalar(conn, EVENTS_SQL) - events_before
        mismatches = scalar(conn, MISMATCH_SQL)

    print(f"\nsent {n} transfers in {send_seconds:.1f} s ({n / send_seconds:.0f}/s)")
    print(f"peak lag {peak_lag} events, caught up in {catch_up_seconds:.1f} s")
    print(
        f"new events {new_events} (expected {2 * n}), mismatched accounts {mismatches}"
    )
    assert new_events == 2 * n
    assert mismatches == 0
