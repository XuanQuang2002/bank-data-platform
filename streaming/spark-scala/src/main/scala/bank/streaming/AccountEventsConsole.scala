package bank.streaming

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, length}

object AccountEventsConsole {
  val Topic = "outbox.event.account"

  // Keep the Kafka metadata and only the size of the Avro value; decoding comes in #29.
  def describe(kafka: DataFrame): DataFrame =
    kafka.select(
      col("key").cast("string").as("account_id"),
      col("partition"),
      col("offset"),
      col("timestamp"),
      length(col("value")).as("value_bytes")
    )

  def main(args: Array[String]): Unit = {
    val bootstrap = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    val spark = SparkSession.builder().appName("account-events-console").getOrCreate()

    // latest: only print new events, not the 100k+ already in the topic.
    val kafka = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrap)
      .option("subscribe", Topic)
      .option("startingOffsets", "latest")
      .load()

    describe(kafka).writeStream
      .format("console")
      .option("truncate", "false")
      .start()
      .awaitTermination()
  }
}