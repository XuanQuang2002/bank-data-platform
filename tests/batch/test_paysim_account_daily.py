from datetime import date, datetime

from pyspark.sql import SparkSession

from batch.paysim_account_daily import add_category, aggregate, clean

SCHEMA = "name_orig string, event_time timestamp, type string, amount double, name_dest string, is_fraud int"
ROWS = [
    ("C1", datetime(2026, 1, 1, 10), "PAYMENT", 10.0, "M1", 0),
    ("C1", datetime(2026, 1, 1, 11), "PAYMENT", 5.0, "M1", 1),
    ("C1", datetime(2026, 1, 1, 12), "TRANSFER", 100.0, "C2", 0),
    ("C1", datetime(2026, 1, 2, 9), "PAYMENT", 7.0, "M1", 0),
    ("C1", datetime(2026, 1, 1, 13), "PAYMENT", 0.0, "M1", 0),
]


def test_aggregate_per_account_day_and_category(spark: SparkSession) -> None:
    transactions = spark.createDataFrame(ROWS, SCHEMA)
    merchants = spark.createDataFrame([("M1", "grocery")], ["merchant_id", "category"])
    result = aggregate(add_category(clean(transactions), merchants)).collect()

    assert {tuple(row) for row in result} == {
        ("C1", date(2026, 1, 1), "grocery", 2, 15.0, 1),
        ("C1", date(2026, 1, 1), "transfer", 1, 100.0, 0),
        ("C1", date(2026, 1, 2), "grocery", 1, 7.0, 0),
    }
