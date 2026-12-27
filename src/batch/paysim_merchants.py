from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PAYSIM_PATH = "s3a://lakehouse/bronze/paysim"
MERCHANT_PATH = "s3a://lakehouse/silver/paysim_merchant"
CATEGORIES = [
    "grocery",
    "restaurant",
    "fuel",
    "travel",
    "electronics",
    "clothing",
    "health",
    "utilities",
]


def build_merchants(transactions: DataFrame) -> DataFrame:
    """One row per PaySim merchant, with a category generated from its id."""
    merchants = (
        transactions.where(F.col("name_dest").startswith("M"))
        .select(F.col("name_dest").alias("merchant_id"))
        .distinct()
    )
    index = F.pmod(F.hash("merchant_id"), F.lit(len(CATEGORIES)))
    categories = F.array(*[F.lit(name) for name in CATEGORIES])
    return merchants.select(
        "merchant_id",
        F.element_at(categories, index + 1).alias("category"),
    )


def main() -> None:
    spark = SparkSession.builder.appName("paysim_merchants").getOrCreate()
    transactions = spark.read.format("delta").load(PAYSIM_PATH)
    build_merchants(transactions).write.format("delta").mode("overwrite").save(
        MERCHANT_PATH
    )
    count = spark.read.format("delta").load(MERCHANT_PATH).count()
    print(f"paysim_merchant: {count} merchants")
    spark.stop()


if __name__ == "__main__":
    main()
