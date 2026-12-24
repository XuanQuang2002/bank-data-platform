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

    test("withReason names every rule a row fails, and is empty for a good row") {
    val spark = SparkSession.builder().master("local[1]").appName("test")
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    import spark.implicits._

    val decoded = Seq(
      (1, 10, "2026-12-14", "VYDAJ", "100.50", "900.00", "2026-12-14T08:00:00+00:00"),  // good
      (2, 99, "2026-12-14", "VYDAJ", "1.00", "899.00", "2026-12-14T08:01:00+00:00"),    // unknown account
      (3, 10, "2026-12-14", "XYZ", "0.00", "899.00", "2026-12-14T08:02:00+00:00"),      // two rules
      (4, 10, "2026-12-14", "PRIJEM", "abc", "899.00", "2026-12-14T08:03:00+00:00"),    // malformed amount
      (5, 10, "2026-12-14", "PRIJEM", "5.00", null, "2026-12-14T08:04:00+00:00")        // no balance
    ).toDF("trans_id", "account_id", "date", "type", "amount", "balance", "created_at")
    val accounts = Seq(10).toDF("account_id")

    val checked = SilverTransactions.withReason(SilverTransactions.toSilver(decoded, "2026-12-14"), accounts)
    val reasons = checked.select("trans_id", "reason").as[(Int, String)].collect().toMap
    val columns = checked.columns.toSeq
    spark.stop()

    assert(reasons == Map(
      1 -> "",
      2 -> "unknown_account",
      3 -> "unknown_type, amount_not_positive",
      4 -> "missing_amount",
      5 -> "missing_balance"))
    assert(columns == Seq("trans_id", "account_id", "date", "type", "amount", "balance",
      "created_at", "event_date", "reason"))
  }

    test("a bad row goes to quarantine with its reason, a good row to silver; a re-run changes neither") {
    val spark = SparkSession.builder().master("local[1]").appName("test")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()
    import spark.implicits._

    val decoded = Seq(
      (1, 10, "2026-12-14", "VYDAJ", "100.50", "900.00", "2026-12-14T08:00:00+00:00"),  // good
      (2, 10, "2026-12-14", "XYZ", "5.00", "895.00", "2026-12-14T08:01:00+00:00")       // bad type
    ).toDF("trans_id", "account_id", "date", "type", "amount", "balance", "created_at")
    val accounts = Seq(10).toDF("account_id")
    val checked = SilverTransactions.withReason(SilverTransactions.toSilver(decoded, "2026-12-14"), accounts)
    val (passed, quarantined) = SilverTransactions.splitChecked(checked)
    val dir = Files.createTempDirectory("silver")
    val silverPath = dir.resolve("transactions").toString
    val quarantinePath = dir.resolve("transactions_quarantine").toString

    def runDay(): (Seq[Int], Seq[(Int, String)]) = {
      SilverTransactions.mergeIntoSilver(passed, silverPath)
      SilverTransactions.writeQuarantine(quarantined, quarantinePath, "2026-12-14")
      val silverIds = spark.read.format("delta").load(silverPath).select("trans_id").as[Int].collect().toSeq
      val held = spark.read.format("delta").load(quarantinePath)
        .select("trans_id", "reason").as[(Int, String)].collect().toSeq
      (silverIds, held)
    }
    val firstRun = runDay()
    val secondRun = runDay()
    // A later run of the day with no bad rows clears the day's quarantine.
    SilverTransactions.writeQuarantine(quarantined.limit(0), quarantinePath, "2026-12-14")
    val heldAfterFix = spark.read.format("delta").load(quarantinePath).count()
    spark.stop()

    assert(firstRun == (Seq(1), Seq((2, "unknown_type"))))
    assert(secondRun == firstRun)
    assert(heldAfterFix == 0)
  }
}