import time
import uuid
from collections.abc import Iterator
from decimal import Decimal

import psycopg
import pytest
from confluent_kafka import Consumer, Message, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from docker.errors import DockerException
from testcontainers.community.kafka import KafkaContainer

from account_consumer.account_consumer_main import (
    DLQ_TOPIC,
    TOPIC,
    consume_one,
    make_consumer,
    make_producer,
)

# Only the fields apply_event reads; the real contract has more (ADR 0005)
EVENT_SCHEMA = """
{"type": "record", "name": "payload", "fields": [
    {"name": "account_id", "type": "int"},
    {"name": "type", "type": "string"},
    {"name": "amount", "type": "string"}
]}
"""

GOOD_EVENT = {"account_id": 1, "type": "PRIJEM", "amount": "100.00"}
TOTALS_SQL = "select event_count, net_amount from consumer.account_totals"


@pytest.fixture(scope="module")
def kafka_bootstrap() -> Iterator[str]:
    """Start one throwaway Kafka (same image as docker-compose) for this file."""
    try:
        kafka = KafkaContainer("confluentinc/cp-kafka:8.4.1").with_kraft()
        kafka.start()
    except DockerException:
        pytest.skip("Docker is not running")
    try:
        yield kafka.get_bootstrap_server()
    finally:
        kafka.stop()


def encode(registry: SchemaRegistryClient, event: dict) -> bytes:
    context = SerializationContext(TOPIC, MessageField.VALUE)
    return AvroSerializer(registry, EVENT_SCHEMA)(event, context)


def produce(bootstrap: str, messages: list[tuple[bytes, str]]) -> None:
    producer = Producer({"bootstrap.servers": bootstrap})
    for value, event_id in messages:
        producer.produce(TOPIC, key="1", value=value, headers={"id": event_id})
    producer.flush()


def consume(
    consumer, producer, conn: psycopg.Connection, deserialize, expected: int
) -> int:
    handled = 0
    deadline = time.monotonic() + 30
    while handled < expected and time.monotonic() < deadline:
        if consume_one(consumer, producer, conn, deserialize):
            handled += 1
    return handled


def committed_and_end(consumer: Consumer) -> tuple[int, int]:
    partition = TopicPartition(TOPIC, 0)
    committed = consumer.committed([partition])[0].offset
    _, end = consumer.get_watermark_offsets(partition)
    return committed, end


def read_one(bootstrap: str, topic: str) -> Message | None:
    reader = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "test-reader",
            "auto.offset.reset": "earliest",
        }
    )
    reader.subscribe([topic])
    msg = None
    deadline = time.monotonic() + 30
    while msg is None and time.monotonic() < deadline:
        msg = reader.poll(1.0)
    reader.close()
    return msg


def run_consumer(
    bootstrap: str, conn: psycopg.Connection, registry, expected: int
) -> tuple[int, int, int]:
    consumer = make_consumer()
    consumer.subscribe([TOPIC])
    deserialize = AvroDeserializer(registry)
    handled = consume(consumer, make_producer(), conn, deserialize, expected)
    committed, end = committed_and_end(consumer)
    consumer.close()
    return handled, committed, end


def test_message_delivered_twice_changes_totals_once(
    kafka_bootstrap: str, conn: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", kafka_bootstrap)
    conn.execute("truncate consumer.processed_events, consumer.account_totals")
    registry = SchemaRegistryClient.new_client({"url": "mock://test"})
    value = encode(registry, GOOD_EVENT)
    event_id = str(uuid.uuid4())
    produce(kafka_bootstrap, [(value, event_id), (value, event_id)])

    handled, committed, end = run_consumer(kafka_bootstrap, conn, registry, 2)

    assert handled == 2
    assert conn.execute(TOTALS_SQL).fetchall() == [(1, Decimal("100.00"))]
    assert committed == end


def test_bad_message_goes_to_dlq_and_next_one_is_applied(
    kafka_bootstrap: str, conn: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", kafka_bootstrap)
    conn.execute("truncate consumer.processed_events, consumer.account_totals")
    registry = SchemaRegistryClient.new_client({"url": "mock://test"})
    bad_id = str(uuid.uuid4())
    good = (encode(registry, GOOD_EVENT), str(uuid.uuid4()))
    produce(kafka_bootstrap, [(b"not avro", bad_id), good])

    handled, committed, end = run_consumer(kafka_bootstrap, conn, registry, 2)

    assert handled == 2
    assert conn.execute(TOTALS_SQL).fetchall() == [(1, Decimal("100.00"))]
    assert committed == end
    dead = read_one(kafka_bootstrap, DLQ_TOPIC)
    assert dead is not None and dead.error() is None
    headers = {key: value.decode() for key, value in dead.headers()}
    assert dead.value() == b"not avro"
    assert headers["id"] == bad_id
    assert headers["error"].startswith("SerializationError")
