package bank.batch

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
}