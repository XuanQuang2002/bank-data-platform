from pyspark.sql import SparkSession

from batch.paysim_merchants import CATEGORIES, build_merchants


def test_one_row_per_merchant_with_a_known_category(spark: SparkSession) -> None:
    names = [("M1",), ("M1",), ("M2",), ("C3",)]
    transactions = spark.createDataFrame(names, ["name_dest"])
    merchants = build_merchants(transactions).collect()

    assert sorted(row.merchant_id for row in merchants) == ["M1", "M2"]
    assert all(row.category in CATEGORIES for row in merchants)
