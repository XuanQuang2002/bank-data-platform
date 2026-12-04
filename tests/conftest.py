from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from docker.errors import DockerException
from testcontainers.community.postgres import PostgresContainer

from replay.load_berka import connect

SCHEMA_BERKA = Path(__file__).parents[1] / "sql" / "schema_berka.sql"
SCHEMA_CONSUMER = Path(__file__).parents[1] / "sql" / "schema_consumer.sql"


@pytest.fixture
def conn(postgres_env: None) -> Iterator[psycopg.Connection]:
    connection = connect()
    yield connection
    connection.rollback()
    connection.close()


@pytest.fixture(scope="session")
def postgres_env() -> Iterator[None]:
    """Start one throwaway Postgres for the test run and point POSTGRES_* at it."""
    try:
        postgres = PostgresContainer(
            "postgres:16", username="test", password="test", dbname="test", driver=None
        )
        postgres.start()
    except DockerException:
        pytest.skip("Docker is not running")
    try:
        with pytest.MonkeyPatch.context() as env:
            env.setenv("POSTGRES_HOST", postgres.get_container_host_ip())
            env.setenv("POSTGRES_PORT", str(postgres.get_exposed_port(5432)))
            env.setenv("POSTGRES_USER", "test")
            env.setenv("POSTGRES_PASSWORD", "test")
            env.setenv("POSTGRES_DB", "test")
            with psycopg.connect(postgres.get_connection_url()) as conn:
                conn.execute(SCHEMA_BERKA.read_text())
            with psycopg.connect(postgres.get_connection_url()) as conn:
                conn.execute(SCHEMA_CONSUMER.read_text())
            yield
    finally:
        postgres.stop()
