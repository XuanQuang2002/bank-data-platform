import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

PAYSIM_CSV = "/opt/data/raw/paysim/PS_20174392719_1491204439457_log.csv"
PAYSIM_PATH = "s3a://lakehouse/bronze/paysim"

HOURS_PER_COPY = 743

ID_STRIDE = 1_000_000_000_000

SCHEMA = StructType(
    [
        StructField("step", IntegerType()),
        StructField("type", StringType()),
        StructField("amount", DoubleType()),
        StructField("name_orig", StringType()),
        StructField("old_balance_orig", DoubleType()),
        StructField("new_balance_orig", DoubleType()),
        StructField("name_dest", StringType()),
        StructField("old_balance_dest", DoubleType()),
        StructField("new_balance_dest", DoubleType()),
        StructField("is_fraud", IntegerType()),
        StructField("is_flagged_fraud", IntegerType()),
    ]
)


def copy_paysim(source: DataFrame, copies: int) -> DataFrame:
    """Repeat PaySim `copies` times; each copy is a later month with its own accounts and ids."""
    numbered = source.withColumn("source_id", F.monotonically_increasing_id())
    copy_numbers = source.sparkSession.range(copies).withColumnRenamed("id", "copy_no")
    step = F.col("step") + F.col("copy_no") * HOURS_PER_COPY
    suffix = F.concat(F.lit("_"), F.col("copy_no").cast("string"))
    start = F.lit("2026-01-01 00:00:00").cast("timestamp")
    return numbered.crossJoin(copy_numbers).select(
        (F.col("copy_no") * ID_STRIDE + F.col("source_id")).alias("trans_id"),
        F.col("copy_no").cast("int").alias("copy_no"),
        step.alias("step"),
        F.timestamp_add("HOUR", step, start).alias("event_time"),
        "type",
        "amount",
        F.concat("name_orig", suffix).alias("name_orig"),
        "old_balance_orig",
        "new_balance_orig",
        F.concat("name_dest", suffix).alias("name_dest"),
        "old_balance_dest",
        "new_balance_dest",
        "is_fraud",
        "is_flagged_fraud",
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Load PaySim into bronze, copied N times."
    )
    parser.add_argument("--copies", type=int, required=True)
    copies = parser.parse_args().copies
    spark = SparkSession.builder.appName("load_paysim").getOrCreate()
    source = spark.read.csv(PAYSIM_CSV, header=True, schema=SCHEMA)
    copy_paysim(source, copies).write.format("delta").mode("overwrite").save(
        PAYSIM_PATH
    )
    loaded = spark.read.format("delta").load(PAYSIM_PATH)
    print(f"paysim: {loaded.count()} rows in {len(loaded.inputFiles())} files")
    spark.stop()


if __name__ == "__main__":
    main()
