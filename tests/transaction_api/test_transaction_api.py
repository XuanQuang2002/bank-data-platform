from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient

import transaction_api.transaction_api_main as main
from replay.load_berka import connect, load_all

client = TestClient(main.app)

FIXTURES = Path(__file__).parents[2] / "fixtures"


@pytest.fixture
def berka_data(postgres_env: None) -> None:
    """Load the fixture files and commit, so the API's own connection can see them."""
    with connect() as conn:
        load_all(conn, FIXTURES)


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
    assert response.json() == {"detail": "database unavailable"}


def test_transactions_are_newest_first(berka_data: None) -> None:
    response = client.get("/accounts/1/transactions")

    assert response.status_code == 200
    rows = response.json()
    assert [row["trans_id"] for row in rows] == [2, 1]
    assert rows[0]["amount"] == "3.70"  # money stays an exact string, never a float


def test_limit_caps_the_number_of_rows(berka_data: None) -> None:
    response = client.get("/accounts/1/transactions?limit=1")

    assert [row["trans_id"] for row in response.json()] == [2]


def test_limit_out_of_range_is_422(berka_data: None) -> None:
    response = client.get("/accounts/1/transactions?limit=101")

    assert response.status_code == 422


def test_unknown_account_is_404(berka_data: None) -> None:
    response = client.get("/accounts/999/transactions")

    assert response.status_code == 404
    assert response.json() == {"detail": "account not found"}
