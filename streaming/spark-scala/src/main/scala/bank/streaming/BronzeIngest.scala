package bank.streaming

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, conv, hex, substring}
import org.apache.spark.sql.streaming.Trigger

object BronzeIngest {
  val Topic = "outbox.event.account"
  val TablePath = "s3a://lakehouse/bronze/account_events"
  val CheckpointPath = "s3a://lakehouse/checkpoints/bronze_account_events"

  // Confluent wire format: byte 1 is a magic 0, bytes 2-5 are the schema id as a big-endian int.
  def schemaId(value: Column): Column =
    conv(hex(substring(value, 2, 4)), 16, 10).cast("int")

  // Bronze keeps every Kafka field unchanged; only the schema id is added, for decoding later.
  def toBronze(kafka: DataFrame): DataFrame =
    kafka.select(
      col("key").cast("string").as("key"),
      col("value"),
      col("headers"),
      col("topic"),
      col("partition"),
      col("offset"),
      col("timestamp").as("kafka_timestamp"),
      schemaId(col("value")).as("schema_id")
    )

  def main(args: Array[String]): Unit = {
    val bootstrap = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    val spark = SparkSession.builder().appName("bronze-ingest").getOrCreate()

    // earliest: on the very first start, copy the whole topic. After that the checkpoint decides.
    val kafka = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrap)
      .option("subscribe", Topic)
      .option("startingOffsets", "earliest")
      .option("includeHeaders", "true")
      .load()

    // A 10 s trigger groups events into fewer, larger Delta commits instead of one per few events.
    toBronze(kafka).writeStream
      .format("delta")
      .option("checkpointLocation", CheckpointPath)
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start(TablePath)
      .awaitTermination()
  }
}