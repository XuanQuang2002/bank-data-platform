import json
import time
import urllib.request

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PAYSIM_PATH = "s3a://lakehouse/bronze/paysim"
MERCHANT_PATH = "s3a://lakehouse/silver/paysim_merchant"
ACCOUNT_DAILY_PATH = "s3a://lakehouse/gold/paysim_account_daily"
METRICS = [
    "shuffleReadBytes",
    "shuffleWriteBytes",
    "memoryBytesSpilled",
    "diskBytesSpilled",
]


def clean(transactions: DataFrame) -> DataFrame:
    """Drop zero-amount rows and keep only the columns the aggregate needs."""
    return transactions.where(F.col("amount") > 0).select(
        F.col("name_orig").alias("account_id"),
        F.to_date("event_time").alias("event_date"),
        "type",
        "amount",
        "name_dest",
        "is_fraud",
    )


def add_category(cleaned: DataFrame, merchants: DataFrame) -> DataFrame:
    """Merchant payments get the merchant's category; everything else gets its type."""
    joined = cleaned.join(merchants, cleaned.name_dest == merchants.merchant_id, "left")
    return joined.select(
        "account_id",
        "event_date",
        F.coalesce("category", F.lower("type")).alias("category"),
        "amount",
        "is_fraud",
    )


def aggregate(enriched: DataFrame) -> DataFrame:
    """One row per account, day and category."""
    return enriched.groupBy("account_id", "event_date", "category").agg(
        F.count("*").alias("tx_count"),
        F.sum("amount").alias("total_amount"),
        F.sum("is_fraud").alias("fraud_count"),
    )


def stage_metrics(spark: SparkSession) -> dict[str, int]:
    """Sum shuffle and spill bytes over every stage of this run, read from the Spark UI."""
    context = spark.sparkContext
    url = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}/stages"
    with urllib.request.urlopen(url) as response:
        stages = json.load(response)
    return {name: sum(stage.get(name, 0) for stage in stages) for name in METRICS}


def main() -> None:
    spark = SparkSession.builder.appName("paysim_account_daily").getOrCreate()
    start = time.monotonic()
    transactions = spark.read.format("delta").load(PAYSIM_PATH)
    merchants = spark.read.format("delta").load(MERCHANT_PATH)
    account_daily = aggregate(add_category(clean(transactions), merchants))
    account_daily.write.format("delta").mode("overwrite").save(ACCOUNT_DAILY_PATH)
    seconds = time.monotonic() - start
    sizes = ", ".join(
        f"{name} {value / 1e9:.2f} GB" for name, value in stage_metrics(spark).items()
    )
    print(f"benchmark: {seconds:.1f} s, {sizes}")
    spark.stop()


if __name__ == "__main__":
    main()
