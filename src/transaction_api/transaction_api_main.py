import datetime
import os
from collections.abc import Iterator
from decimal import Decimal
from typing import Annotated

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query
from psycopg.rows import class_row
from pydantic import BaseModel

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
