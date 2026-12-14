package bank.batch

import java.time.LocalDate

import bank.streaming.{AccountSpend, BronzeIngest}
import io.delta.tables.DeltaTable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, lit, to_date}

object SilverTransactions {
  val TablePath = "s3a://lakehouse/silver/transactions"
  // Decoded events -> one typed row per trans_id for one day (UTC).
  // Transactions never change, so any copy of a duplicate is as good as another.
  def toSilver(decoded: DataFrame, date: String): DataFrame =
    decoded
      .select(
        col("trans_id"),
        col("account_id"),
        col("date").cast("date").as("date"),
        col("type"),
        col("amount").cast("decimal(12,2)").as("amount"),
        col("balance").cast("decimal(12,2)").as("balance"),
        col("created_at").cast("timestamp").as("created_at"))
      .withColumn("event_date", to_date(col("created_at")))
      .filter(col("event_date") === lit(date).cast("date"))
      .dropDuplicates("trans_id")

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
    mergeIntoSilver(silver, TablePath)
    spark.stop()
  }
}