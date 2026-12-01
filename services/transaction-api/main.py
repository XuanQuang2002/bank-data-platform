import os

import psycopg
from fastapi import FastAPI
from fastapi.responses import JSONResponse

app = FastAPI(title="Transaction API")


def connect() -> psycopg.Connection:
    # Host is localhost on the Mac but "postgres" inside Docker Compose
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=5432,
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        connect_timeout=2,
    )


@app.get("/health")
def health() -> JSONResponse:
    try:
        with connect() as conn:
            conn.execute("select 1")
    except psycopg.OperationalError:
        return JSONResponse(status_code=503, content={"status": "database unavailable"})
    return JSONResponse(content={"status": "ok"})
