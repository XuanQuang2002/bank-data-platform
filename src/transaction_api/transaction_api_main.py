import datetime
import hashlib
import os
from collections.abc import Iterator
from decimal import Decimal
from typing import Annotated

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Query
from psycopg.rows import class_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

app = FastAPI(title="Transaction API")

ACCOUNT_EXISTS_SQL = "select 1 from berka.account where account_id = %s"

TRANSACTIONS_SQL = """
    select trans_id, account_id, date, type, operation, amount, balance,
           k_symbol, bank, account, created_at
    from berka.trans
    where account_id = %s
    order by date desc, trans_id desc
    limit %s
"""
LOCK_ACCOUNTS_SQL = """
    select account_id
    from berka.account
    where account_id = any(%s)
    order by account_id
    for update
"""

LATEST_BALANCE_SQL = """
    select balance
    from berka.trans
    where account_id = %s
    order by date desc, trans_id desc
    limit 1
"""

INSERT_TRANS_SQL = """
    insert into berka.trans (account_id, date, type, operation, amount, balance, account)
    values (%s, current_date, %s, %s, %s, %s, %s)
    returning trans_id, account_id, date, type, operation, amount, balance,
              k_symbol, bank, account, created_at
"""

CLAIM_KEY_SQL = """
    insert into berka.idempotency_keys (key, request_hash, response)
    values (%s, %s, '{}')
    on conflict (key) do nothing
"""

SAVED_KEY_SQL = """
    select request_hash, response
    from berka.idempotency_keys
    where key = %s
"""

SAVE_RESPONSE_SQL = """
    update berka.idempotency_keys
    set response = %s
    where key = %s
"""

INSERT_OUTBOX_SQL = """
    insert into berka.outbox (aggregatetype, aggregateid, type, payload)
    values ('account', %s, 'TransactionPosted', %s)
"""

EVENT_FIELDS = {
    "trans_id",
    "account_id",
    "date",
    "type",
    "amount",
    "balance",
    "created_at",
}


class Transaction(BaseModel):
    trans_id: int
    account_id: int
    date: datetime.date
    type: str
    operation: str | None
    amount: Decimal
    balance: Decimal
    k_symbol: str | None
    bank: str | None
    account: str | None
    created_at: datetime.datetime


class TransferRequest(BaseModel):
    from_account_id: int
    to_account_id: int
    amount: Annotated[Decimal, Field(gt=0, decimal_places=2)]


class TransferResponse(BaseModel):
    debit: Transaction
    credit: Transaction


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        connect_timeout=2,
    )


def get_conn() -> Iterator[psycopg.Connection]:
    """Give each request its own connection, closed when the request ends."""
    try:
        conn = connect()
    except psycopg.OperationalError:
        raise HTTPException(status_code=503, detail="database unavailable")
    with conn:
        yield conn


def latest_balance(conn: psycopg.Connection, account_id: int) -> Decimal:
    """Balance after the account's newest transaction (see docs/adr/0001)."""
    row = conn.execute(LATEST_BALANCE_SQL, (account_id,)).fetchone()
    return row[0] if row else Decimal(0)


def insert_trans(conn: psycopg.Connection, values: tuple) -> Transaction:
    with conn.cursor(row_factory=class_row(Transaction)) as cursor:
        return cursor.execute(INSERT_TRANS_SQL, values).fetchone()


def insert_outbox(conn: psycopg.Connection, trans: Transaction) -> None:
    """Record the event in the same transaction as the row (see docs/adr/0003)."""
    event = trans.model_dump(mode="json", include=EVENT_FIELDS)
    conn.execute(INSERT_OUTBOX_SQL, (str(trans.account_id), Jsonb(event)))


def claim_key(
    conn: psycopg.Connection, key: str, request_hash: str
) -> TransferResponse | None:
    """Claim a new key and return None, or return the response saved for a used key."""
    if conn.execute(CLAIM_KEY_SQL, (key, request_hash)).rowcount == 1:
        return None
    saved_hash, saved_response = conn.execute(SAVED_KEY_SQL, (key,)).fetchone()
    if saved_hash != request_hash:
        raise HTTPException(
            status_code=422, detail="idempotency key reused with a different request"
        )
    return TransferResponse.model_validate(saved_response)


def post_transfer(
    conn: psycopg.Connection, transfer: TransferRequest
) -> TransferResponse:
    """Lock both accounts, check the balance, write the debit and credit rows."""
    sender, receiver, amount = (
        transfer.from_account_id,
        transfer.to_account_id,
        transfer.amount,
    )
    locked = conn.execute(LOCK_ACCOUNTS_SQL, ([sender, receiver],)).fetchall()
    if len(locked) != 2:
        raise HTTPException(status_code=404, detail="account not found")
    sender_balance = latest_balance(conn, sender)
    if sender_balance < amount:
        raise HTTPException(status_code=409, detail="insufficient funds")
    receiver_balance = latest_balance(conn, receiver)
    debit = insert_trans(
        conn,
        (
            sender,
            "VYDAJ",
            "PREVOD NA UCET",
            amount,
            sender_balance - amount,
            str(receiver),
        ),
    )
    credit = insert_trans(
        conn,
        (
            receiver,
            "PRIJEM",
            "PREVOD Z UCTU",
            amount,
            receiver_balance + amount,
            str(sender),
        ),
    )
    insert_outbox(conn, debit)
    insert_outbox(conn, credit)
    return TransferResponse(debit=debit, credit=credit)


@app.get("/health")
def health(conn: Annotated[psycopg.Connection, Depends(get_conn)]) -> dict[str, str]:
    conn.execute("select 1")
    return {"status": "ok"}


@app.get("/accounts/{account_id}/transactions")
def list_transactions(
    account_id: int,
    conn: Annotated[psycopg.Connection, Depends(get_conn)],
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> list[Transaction]:
    """Newest transactions first; 404 if the account does not exist."""
    if conn.execute(ACCOUNT_EXISTS_SQL, (account_id,)).fetchone() is None:
        raise HTTPException(status_code=404, detail="account not found")
    with conn.cursor(row_factory=class_row(Transaction)) as cursor:
        return cursor.execute(TRANSACTIONS_SQL, (account_id, limit)).fetchall()


@app.post("/transfers", status_code=201)
def create_transfer(
    transfer: TransferRequest,
    idempotency_key: Annotated[str, Header(min_length=1)],
    conn: Annotated[psycopg.Connection, Depends(get_conn)],
) -> TransferResponse:
    """Move money once per Idempotency-Key; a retry gets the saved response back."""
    if transfer.from_account_id == transfer.to_account_id:
        raise HTTPException(
            status_code=422, detail="cannot transfer to the same account"
        )
    request_hash = hashlib.sha256(transfer.model_dump_json().encode()).hexdigest()
    with conn.transaction():
        saved = claim_key(conn, idempotency_key, request_hash)
        if saved is not None:
            return saved
        response = post_transfer(conn, transfer)
        conn.execute(
            SAVE_RESPONSE_SQL,
            (Jsonb(response.model_dump(mode="json")), idempotency_key),
        )
    return response
