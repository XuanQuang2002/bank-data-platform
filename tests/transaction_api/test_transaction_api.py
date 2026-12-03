import uuid
from pathlib import Path

import httpx2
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


def trans_count() -> int:
    with connect() as conn:
        return conn.execute("select count(*) from berka.trans").fetchone()[0]


def transfer(from_id: int, to_id: int, amount: str) -> httpx2.Response:
    body = {"from_account_id": from_id, "to_account_id": to_id, "amount": amount}
    headers = {"Idempotency-Key": str(uuid.uuid4())}
    return client.post("/transfers", json=body, headers=headers)


def test_transfer_writes_debit_and_credit(berka_data: None) -> None:
    response = transfer(1, 2, "100.00")

    assert response.status_code == 201
    debit, credit = response.json()["debit"], response.json()["credit"]
    assert (debit["account_id"], debit["type"], debit["balance"]) == (
        1,
        "VYDAJ",
        "603.70",
    )
    assert (credit["account_id"], credit["type"], credit["balance"]) == (
        2,
        "PRIJEM",
        "50.00",
    )
    assert (debit["account"], credit["account"]) == ("2", "1")
    assert debit["bank"] is None
    newest = client.get("/accounts/1/transactions?limit=1").json()[0]
    assert newest["trans_id"] == debit["trans_id"]


def test_insufficient_funds_is_409_and_writes_nothing(berka_data: None) -> None:
    response = transfer(2, 1, "10.00")

    assert response.status_code == 409
    assert response.json() == {"detail": "insufficient funds"}
    assert trans_count() == 3


def test_unknown_account_in_transfer_is_404(berka_data: None) -> None:
    response = transfer(1, 999, "10.00")

    assert response.status_code == 404
    assert trans_count() == 3


@pytest.mark.parametrize(
    ("from_id", "to_id", "amount"),
    [(1, 2, "0"), (1, 2, "-5.00"), (1, 2, "1.234"), (1, 1, "10.00")],
)
def test_invalid_transfer_is_422(
    berka_data: None, from_id: int, to_id: int, amount: str
) -> None:
    assert transfer(from_id, to_id, amount).status_code == 422
    assert trans_count() == 3


def test_failure_after_debit_rolls_back_both_rows(
    berka_data: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_insert = main.insert_trans
    calls = []

    def insert_then_crash(conn: psycopg.Connection, values: tuple) -> main.Transaction:
        calls.append(values)
        if len(calls) == 2:
            raise RuntimeError("crash between debit and credit")
        return real_insert(conn, values)

    monkeypatch.setattr(main, "insert_trans", insert_then_crash)

    with pytest.raises(RuntimeError):
        transfer(1, 2, "100.00")
    assert trans_count() == 3
