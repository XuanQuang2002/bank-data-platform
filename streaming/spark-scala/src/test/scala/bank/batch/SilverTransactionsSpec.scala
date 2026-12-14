package bank.batch

import java.nio.file.Files
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{DateType, DecimalType, TimestampType}
import org.scalatest.funsuite.AnyFunSuite

class SilverTransactionsSpec extends AnyFunSuite {
  test("toSilver keeps one typed row per trans_id for the given UTC day") {
    val spark = SparkSession.builder().master("local[1]").appName("test")
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    import spark.implicits._

    // Same columns as AccountSpend.decode returns: every value is still a string or an int.
    val decoded = Seq(
      (1, 10, "2026-12-14", "VYDAJ", "100.50", "900.00", "2026-12-14T08:00:00+00:00"),
      (1, 10, "2026-12-14", "VYDAJ", "100.50", "900.00", "2026-12-14T08:00:00+00:00"), // duplicate
      (2, 10, "2026-12-14", "PRIJEM", "50.00", "950.50", "2026-12-14T23:59:59+00:00"),
      (3, 11, "2026-12-15", "VYDAJ", "1.00", "10.00", "2026-12-15T00:00:00+00:00"),  // next day
      (4, 11, "2026-12-15", "VYDAJ", "2.00", "8.00", "2026-12-15T00:30:00+02:00")    // 22:30 UTC on the 14th
    ).toDF("trans_id", "account_id", "date", "type", "amount", "balance", "created_at")

    val silver = SilverTransactions.toSilver(decoded, "2026-12-14")
    val ids = silver.select("trans_id").as[Int].collect().sorted.toSeq
    val firstAmount = silver.filter("trans_id = 1").select("amount").as[BigDecimal].first()
    spark.stop()

    assert(ids == Seq(1, 2, 4))
    assert(firstAmount == BigDecimal("100.50"))
    assert(silver.schema("amount").dataType == DecimalType(12, 2))
    assert(silver.schema("created_at").dataType == TimestampType)
    assert(silver.schema("date").dataType == DateType)
    assert(silver.schema("event_date").dataType == DateType)
  }

  test("mergeIntoSilver twice for the same day gives the same rows") {
    val spark = SparkSession.builder().master("local[1]").appName("test")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()
    import spark.implicits._

    val decoded = Seq(
      (1, 10, "2026-12-14", "VYDAJ", "100.50", "900.00", "2026-12-14T08:00:00+00:00"),
      (1, 10, "2026-12-14", "VYDAJ", "100.50", "900.00", "2026-12-14T08:00:00+00:00"), // duplicate
      (2, 10, "2026-12-14", "PRIJEM", "50.00", "950.50", "2026-12-14T09:00:00+00:00")
    ).toDF("trans_id", "account_id", "date", "type", "amount", "balance", "created_at")
    val silver = SilverTransactions.toSilver(decoded, "2026-12-14")
    val path = Files.createTempDirectory("silver").resolve("transactions").toString

    SilverTransactions.mergeIntoSilver(silver, path)
    val firstRun = spark.read.format("delta").load(path).orderBy("trans_id").collect().toSeq
    SilverTransactions.mergeIntoSilver(silver, path)
    val secondRun = spark.read.format("delta").load(path).orderBy("trans_id").collect().toSeq
    spark.stop()

    assert(firstRun.map(_.getAs[Int]("trans_id")) == Seq(1, 2))
    assert(secondRun == firstRun)
  }
}