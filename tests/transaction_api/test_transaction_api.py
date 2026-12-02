import psycopg
import pytest
from fastapi.testclient import TestClient

import transaction_api.transaction_api_main as main

client = TestClient(main.app)


def test_health_is_ok_when_database_is_up(postgres_env: None) -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_health_is_503_when_database_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken_connect() -> psycopg.Connection:
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(main, "connect", broken_connect)

    response = client.get("/health")

    assert response.status_code == 503
    assert response.json() == {"status": "database unavailable"}
