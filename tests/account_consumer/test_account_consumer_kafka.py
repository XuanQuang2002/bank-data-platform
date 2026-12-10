import time
import uuid
from collections.abc import Iterator
from decimal import Decimal

import psycopg
import pytest
from confluent_kafka import Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from docker.errors import DockerException
from testcontainers.community.kafka import KafkaContainer

from account_consumer.account_consumer_main import (
    TOPIC,
    consume_one,
    make_consumer,
    make_producer,
)

EVENT_SCHEMA = """
{"type": "record", "name": "payload", "fields": [
    {"name": "account_id", "type": "int"},
    {"name": "type", "type": "string"},
    {"name": "amount", "type": "string"}
]}
"""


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


def produce_twice(bootstrap: str, value: bytes, event_id: str) -> None:
    producer = Producer({"bootstrap.servers": bootstrap})
    for _ in range(2):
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


def test_message_delivered_twice_changes_totals_once(
    kafka_bootstrap: str, conn: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn.execute("truncate consumer.processed_events, consumer.account_totals")
    registry = SchemaRegistryClient.new_client({"url": "mock://test"})
    context = SerializationContext(TOPIC, MessageField.VALUE)
    event = {"account_id": 1, "type": "PRIJEM", "amount": "100.00"}
    value = AvroSerializer(registry, EVENT_SCHEMA)(event, context)
    produce_twice(kafka_bootstrap, value, str(uuid.uuid4()))

    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", kafka_bootstrap)
    consumer = make_consumer()
    consumer.subscribe([TOPIC])
    handled = consume(
        consumer, make_producer(), conn, AvroDeserializer(registry), expected=2
    )
    committed = consumer.committed([TopicPartition(TOPIC, 0)])[0].offset
    consumer.close()

    assert handled == 2
    totals = conn.execute(
        "select event_count, net_amount from consumer.account_totals"
    ).fetchall()
    assert totals == [(1, Decimal("100.00"))]
    assert committed == 2
