"""Kafka consumer that keeps per-account totals and applies each event exactly once."""

import os
from decimal import Decimal

import psycopg
from confluent_kafka import Consumer, KafkaException, Message
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from replay.load_berka import connect

TOPIC = "outbox.event.account"
GROUP_ID = "account-consumer"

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


def make_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": os.environ.get(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def make_deserializer() -> AvroDeserializer:
    url = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8085")
    return AvroDeserializer(SchemaRegistryClient.new_client({"url": url}))


def event_id(msg: Message) -> str:
    headers = dict(msg.headers() or [])
    return headers["id"].decode()


def consume_one(
    consumer: Consumer, conn: psycopg.Connection, deserialize: AvroDeserializer
) -> bool:
    """Poll one message, apply it, then commit its offset. False if none arrived."""
    msg = consumer.poll(1.0)
    if msg is None:
        return False
    if msg.error():
        raise KafkaException(msg.error())
    context = SerializationContext(msg.topic(), MessageField.VALUE)
    event = deserialize(msg.value(), context)
    apply_event(conn, event_id(msg), event)
    consumer.commit(message=msg, asynchronous=False)
    return True


def main() -> None:
    conn = connect()
    consumer = make_consumer()
    deserialize = make_deserializer()
    consumer.subscribe([TOPIC])
    count = 0
    try:
        while True:
            if consume_one(consumer, conn, deserialize):
                count += 1
                if count % 1_000 == 0:
                    print(f"processed {count} messages", flush=True)
    except KeyboardInterrupt:
        print(f"stopping after {count} messages")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
