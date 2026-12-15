from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

# One session for all batch tests: Spark reads spark.jars.packages only when its JVM starts,
# so a second session with other packages in the same test run would not get them.
PACKAGES = "io.delta:delta-spark_4.2_2.13:4.4.1,org.postgresql:postgresql:42.7.15"


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )
    yield session
    session.stop()
