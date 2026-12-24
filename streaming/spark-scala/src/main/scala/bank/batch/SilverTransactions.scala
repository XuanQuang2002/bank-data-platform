package bank.batch

import java.time.LocalDate

import bank.streaming.{AccountSpend, BronzeIngest}
import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{broadcast, col, concat_ws, lit, to_date, when}
import org.apache.spark.sql.types.DecimalType

object SilverTransactions {
  val TablePath = "s3a://lakehouse/silver/transactions"
  val QuarantinePath = "s3a://lakehouse/silver/transactions_quarantine"
  val AccountPath = "s3a://lakehouse/silver/account"
  val KnownTypes = Seq("PRIJEM", "VYDAJ", "VYBER")
  // Decoded events -> one typed row per trans_id for one day (UTC).
  // Transactions never change, so any copy of a duplicate is as good as another.
  def toSilver(decoded: DataFrame, date: String): DataFrame =
    decoded
      .select(
        col("trans_id"),
        col("account_id"),
        col("date").cast("date").as("date"),
        col("type"),
        // try_cast: a malformed amount becomes null (and is quarantined) instead of failing the job.
        col("amount").try_cast(DecimalType(12, 2)).as("amount"),
        col("balance").try_cast(DecimalType(12, 2)).as("balance"),
        col("created_at").cast("timestamp").as("created_at"))
      .withColumn("event_date", to_date(col("created_at")))
      .filter(col("event_date") === lit(date).cast("date"))
      .dropDuplicates("trans_id")

  // Adds `reason`: every rule the row fails, comma-separated, or "" when it passes.
  // concat_ws skips the nulls that `when` gives for the rules that pass.
  def withReason(silver: DataFrame, accounts: DataFrame): DataFrame = {
    val known = accounts.select(col("account_id"), lit(true).as("known_account"))
    silver
      .join(broadcast(known), Seq("account_id"), "left")
      .withColumn("reason", concat_ws(", ",
        when(col("trans_id").isNull, "missing_trans_id"),
        when(col("known_account").isNull, "unknown_account"),
        when(col("type").isNull || !col("type").isin(KnownTypes: _*), "unknown_type"),
        when(col("amount").isNull, "missing_amount"),
        when(col("amount") <= 0, "amount_not_positive"),
        when(col("balance").isNull, "missing_balance")))
      .select((silver.columns :+ "reason").map(col).toSeq: _*)
  }

  // Rows with an empty reason go to silver (without the column); the rest keep their reason.
  def splitChecked(checked: DataFrame): (DataFrame, DataFrame) =
    (checked.filter(col("reason") === "").drop("reason"), checked.filter(col("reason") =!= ""))

  // Replaces the day's quarantine, so a re-run (for example after a late account arrived)
  // leaves no stale rows. An empty day is written too, and clears the day.
  def writeQuarantine(quarantined: DataFrame, path: String, date: String): Unit =
    quarantined.write.format("delta")
      .mode("overwrite")
      .option("replaceWhere", s"event_date = '$date'")
      .partitionBy("event_date")
      .save(path)

  // Insert-only MERGE: a transaction already in silver is left alone, so a re-run adds nothing.
  // event_date in the condition lets Delta read only that day's partition.
  def mergeIntoSilver(silver: DataFrame, path: String): Unit = {
    val spark = silver.sparkSession
    DeltaTable.createIfNotExists(spark)
      .location(path)
      .addColumns(silver.schema)
      .partitionedBy("event_date")
      .execute()

    DeltaTable.forPath(spark, path).as("t")
      .merge(silver.as("s"), "t.event_date = s.event_date and t.trans_id = s.trans_id")
      .whenNotMatched().insertAll()
      .execute()
  }
  def main(args: Array[String]): Unit = {
    // LocalDate.parse fails fast on a bad date instead of silently matching nothing.
    val date = args match {
      case Array("--date", d) => LocalDate.parse(d).toString
      case _ => throw new IllegalArgumentException("usage: SilverTransactions --date YYYY-MM-DD")
    }
    val spark = SparkSession.builder().appName("silver-transactions").getOrCreate()

    // An event reaches Kafka after it is created, so bronze files from before the day are skipped.
    val bronze = spark.read.format("delta").load(BronzeIngest.TablePath)
      .filter(col("kafka_timestamp") >= lit(date).cast("timestamp"))
    val silver = toSilver(AccountSpend.decode(bronze, AccountSpend.fetchSchema()), date)
    val accounts = spark.read.format("delta").load(AccountPath)
    // cache: the checked rows are used four times (merge, quarantine, two counts); decode bronze once.
    val checked = withReason(silver, accounts).cache()
    val (passed, quarantined) = splitChecked(checked)
    mergeIntoSilver(passed, TablePath)
    writeQuarantine(quarantined, QuarantinePath, date)
    println(s"silver $date: ${passed.count()} passed, ${quarantined.count()} quarantined")
    spark.stop()
  }
}