import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# Berka reference tables. They are small, so every run copies them whole.
TABLES = ["account", "client", "disp", "district", "card", "loan"]
SILVER_ROOT = "s3a://lakehouse/silver"


def client_without_pii(client: DataFrame) -> DataFrame:
    """Replace birth_number (YYMMDD, month + 50 for women) with birth_date and gender."""
    month = F.substring("birth_number", 3, 2).cast("int")
    is_female = month > 50
    birth_date = F.make_date(
        F.substring("birth_number", 1, 2).cast("int") + 1900,
        F.when(is_female, month - 50).otherwise(month),
        F.substring("birth_number", 5, 2).cast("int"),
    )
    return client.select(
        "client_id",
        birth_date.alias("birth_date"),
        F.when(is_female, "F").otherwise("M").alias("gender"),
        "district_id",
    )


def read_table(
    spark: SparkSession, url: str, table: str, user: str, password: str
) -> DataFrame:
    """Read one berka table over JDBC. The password is a property, so it is not in the URL."""
    properties = {"user": user, "password": password, "driver": "org.postgresql.Driver"}
    return spark.read.jdbc(url, f"berka.{table}", properties=properties)


def copy_all(
    spark: SparkSession, url: str, user: str, password: str, root: str
) -> None:
    """Overwrite every silver reference table, so a re-run gives the same tables."""
    for table in TABLES:
        rows = read_table(spark, url, table, user, password)
        if table == "client":
            rows = client_without_pii(rows)
        rows.write.format("delta").mode("overwrite").save(f"{root}/{table}")


def main() -> None:
    url = f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}"
    password = os.environ["LAKE_READER_PASSWORD"]
    spark = SparkSession.builder.appName("reference_tables").getOrCreate()
    copy_all(spark, url, "lake_reader", password, SILVER_ROOT)
    spark.stop()


if __name__ == "__main__":
    main()
