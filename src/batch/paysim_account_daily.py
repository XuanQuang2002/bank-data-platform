from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PAYSIM_PATH = "s3a://lakehouse/bronze/paysim"
MERCHANT_PATH = "s3a://lakehouse/silver/paysim_merchant"
ACCOUNT_DAILY_PATH = "s3a://lakehouse/gold/paysim_account_daily"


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


def main() -> None:
    spark = SparkSession.builder.appName("paysim_account_daily").getOrCreate()
    transactions = spark.read.format("delta").load(PAYSIM_PATH)
    merchants = spark.read.format("delta").load(MERCHANT_PATH)
    account_daily = aggregate(add_category(clean(transactions), merchants))
    account_daily.write.format("delta").mode("overwrite").save(ACCOUNT_DAILY_PATH)
    spark.stop()


if __name__ == "__main__":
    main()
