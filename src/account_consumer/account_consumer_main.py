"""Kafka consumer that keeps per-account totals and applies each event exactly once."""

from decimal import Decimal

import psycopg

CLAIM_EVENT_SQL = """
insert into consumer.processed_events (event_id) values (%s)
on conflict (event_id) do nothing
"""

ADD_TO_TOTALS_SQL = """
insert into consumer.account_totals (account_id, event_count, net_amount)
values (%s, 1, %s)
on conflict (account_id) do update set
    event_count = account_totals.event_count + 1,
    net_amount = account_totals.net_amount + excluded.net_amount,
    updated_at = now()
"""

CREDIT_TYPES = {"PRIJEM"}
DEBIT_TYPES = {"VYDAJ", "VYBER"}


def signed_amount(event: dict) -> Decimal:
    amount = Decimal(event["amount"])
    if event["type"] in CREDIT_TYPES:
        return amount
    if event["type"] in DEBIT_TYPES:
        return -amount
    raise ValueError(f"unknown transaction type: {event['type']}")


def apply_event(conn: psycopg.Connection, event_id: str, event: dict) -> bool:
    """Add the event to its account's totals. Returns False if it was already applied."""
    with conn.transaction():
        claimed = conn.execute(CLAIM_EVENT_SQL, (event_id,)).rowcount == 1
        if claimed:
            amount = signed_amount(event)
            conn.execute(ADD_TO_TOTALS_SQL, (event["account_id"], amount))
    return claimed
