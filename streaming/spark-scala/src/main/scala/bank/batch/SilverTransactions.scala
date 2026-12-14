package bank.batch

import io.delta.tables.DeltaTable
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, lit, to_date}

object SilverTransactions {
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
}