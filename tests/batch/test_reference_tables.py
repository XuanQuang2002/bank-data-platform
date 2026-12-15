import os
from datetime import date
from pathlib import Path

import psycopg
from pyspark.sql import Row, SparkSession

from batch.reference_tables import TABLES, client_without_pii, copy_all
from replay.load_berka import load_all

FIXTURES = Path(__file__).parents[2] / "fixtures"
CLIENT_SCHEMA = "client_id int, birth_number string, district_id int"


def read_all(spark: SparkSession, root: Path) -> dict[str, list[Row]]:
    return {t: spark.read.format("delta").load(f"{root}/{t}").collect() for t in TABLES}


def test_client_without_pii_derives_birth_date_and_gender(spark: SparkSession) -> None:
    rows = [(1, "706213", 18), (2, "450204", 1)]
    client = spark.createDataFrame(rows, CLIENT_SCHEMA)

    result = client_without_pii(client)

    assert result.columns == ["client_id", "birth_date", "gender", "district_id"]
    assert sorted(result.collect()) == [
        (1, date(1970, 12, 13), "F", 18),
        (2, date(1945, 2, 4), "M", 1),
    ]


def test_copy_all_twice_matches_postgres(
    spark: SparkSession, conn: psycopg.Connection, tmp_path: Path
) -> None:
    load_all(conn, FIXTURES)
    conn.commit()  # Spark reads over its own JDBC connection, so the rows must be committed
    url = (
        f"jdbc:postgresql://{os.environ['POSTGRES_HOST']}:{os.environ['POSTGRES_PORT']}"
        f"/{os.environ['POSTGRES_DB']}"
    )
    user, password = os.environ["POSTGRES_USER"], os.environ["POSTGRES_PASSWORD"]

    copy_all(spark, url, user, password, str(tmp_path))
    first = read_all(spark, tmp_path)
    copy_all(spark, url, user, password, str(tmp_path))
    second = read_all(spark, tmp_path)

    for table in TABLES:
        count = conn.execute(f"select count(*) from berka.{table}").fetchone()[0]
        assert len(first[table]) == count, table
        assert sorted(second[table]) == sorted(first[table]), table
    assert "birth_number" not in first["client"][0].asDict()
