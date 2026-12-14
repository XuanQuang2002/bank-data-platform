from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from batch.gold_daily_balance import daily_balances

# Silver columns that daily_balances reads.
SILVER_SCHEMA = (
    "trans_id int, account_id int, type string, amount decimal(12,2), "
    "balance decimal(12,2), created_at timestamp, event_date date"
)


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield session
    session.stop()


def test_daily_balances_totals_and_closing_balance(spark: SparkSession) -> None:
    day = date(2026, 12, 14)
    t8 = datetime(2026, 12, 14, 8)
    t9 = datetime(2026, 12, 14, 9)
    t10 = datetime(2026, 12, 14, 10)
    rows = [
        (1, 10, "PRIJEM", Decimal("500.00"), Decimal("1500.00"), t8, day),
        (2, 10, "VYDAJ", Decimal("100.00"), Decimal("1400.00"), t9, day),
        # Same time as trans 2, so the higher trans_id is the day's last transaction.
        (4, 10, "VYBER", Decimal("50.00"), Decimal("1350.00"), t9, day),
        (3, 11, "PRIJEM", Decimal("20.00"), Decimal("20.00"), t10, day),
    ]
    silver = spark.createDataFrame(rows, SILVER_SCHEMA)

    result = {
        r.account_id: (r.tx_count, r.debit_total, r.credit_total, r.closing_balance)
        for r in daily_balances(silver).collect()
    }

    assert result == {
        10: (3, Decimal("150.00"), Decimal("500.00"), Decimal("1350.00")),
        11: (1, Decimal("0.00"), Decimal("20.00"), Decimal("20.00")),
    }
