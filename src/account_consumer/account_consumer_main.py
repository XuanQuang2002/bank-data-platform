"""Kafka consumer that keeps per-account totals and applies each event exactly once."""

import os
from decimal import Decimal, InvalidOperation

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    SerializationError,
)

from replay.load_berka import connect

TOPIC = "outbox.event.account"
DLQ_TOPIC = f"{TOPIC}.dlq"
GROUP_ID = "account-consumer"

# Errors caused by the message itself. Anything else (database down, Kafka, Schema
# Registry) crashes the consumer so the message is retried after a restart (ADR 0007).
POISON_ERRORS = (SerializationError, KeyError, ValueError, TypeError, InvalidOperation)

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


def bootstrap_servers() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def make_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers(),
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )


def make_producer() -> Producer:
    return Producer({"bootstrap.servers": bootstrap_servers()})


def make_deserializer() -> AvroDeserializer:
    url = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8085")
    return AvroDeserializer(SchemaRegistryClient.new_client({"url": url}))


def event_id(msg: Message) -> str:
    headers = dict(msg.headers() or [])
    return headers["id"].decode()


def raise_on_delivery_error(error: KafkaError | None, msg: Message) -> None:
    if error is not None:
        raise KafkaException(error)


def dead_letter(producer: Producer, msg: Message, error: Exception) -> None:
    """Copy the original message unchanged to the DLQ, plus where it came from and why."""
    headers = list(msg.headers() or [])
    headers += [
        ("error", f"{type(error).__name__}: {error}"),
        ("source_partition", str(msg.partition())),
        ("source_offset", str(msg.offset())),
    ]
    producer.produce(
        DLQ_TOPIC,
        key=msg.key(),
        value=msg.value(),
        headers=headers,
        on_delivery=raise_on_delivery_error,
    )
    producer.flush()


def handle(
    conn: psycopg.Connection, msg: Message, deserialize: AvroDeserializer
) -> None:
    context = SerializationContext(msg.topic(), MessageField.VALUE)
    event = deserialize(msg.value(), context)
    apply_event(conn, event_id(msg), event)


def consume_one(
    consumer: Consumer,
    producer: Producer,
    conn: psycopg.Connection,
    deserialize: AvroDeserializer,
) -> bool:
    """Poll one message, apply or dead-letter it, then commit its offset."""
    msg = consumer.poll(1.0)
    if msg is None:
        return False
    if msg.error():
        raise KafkaException(msg.error())
    try:
        handle(conn, msg, deserialize)
    except POISON_ERRORS as error:
        dead_letter(producer, msg, error)
        print(f"dead-lettered offset {msg.offset()}: {error}", flush=True)
    consumer.commit(message=msg, asynchronous=False)
    return True


def main() -> None:
    conn = connect()
    consumer = make_consumer()
    producer = make_producer()
    deserialize = make_deserializer()
    consumer.subscribe([TOPIC])
    count = 0
    try:
        while True:
            if consume_one(consumer, producer, conn, deserialize):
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
