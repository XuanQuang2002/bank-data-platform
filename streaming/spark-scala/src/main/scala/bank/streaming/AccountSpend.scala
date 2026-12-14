package bank.streaming

import org.apache.avro.Schema
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.avro.functions.from_avro
import org.apache.spark.sql.functions.{col, count, lit, substr, sum, when, window}
import org.apache.spark.sql.streaming.Trigger

import scala.io.Source
import scala.jdk.CollectionConverters._

object AccountSpend {
  // The only payload version this job reads (Schema Registry id 2). Other ids are skipped.
  val SchemaId = 2
  val TablePath = "s3a://lakehouse/gold/account_spend_5m"
  val CheckpointPath = "s3a://lakehouse/checkpoints/gold_account_spend_5m"

  // The registry schema is ["null", record]. Spark can only decode a record at the top level,
  // so we read with just the record part as the reader schema.
  def recordSchema(schemaJson: String): String = {
    val union = new Schema.Parser().parse(schemaJson)
    union.getTypes.asScala.find(_.getType == Schema.Type.RECORD).get.toString
  }

  // A bronze value is a 5-byte Confluent header followed by Avro bytes.
  // Drop the header (Avro starts at byte 6), then decode: writer schema = registry schema,
  // reader schema ("avroSchema" option) = its record part.

  def decode(bronze: DataFrame, schemaJson: String): DataFrame = {
    val options = Map("avroSchema" -> recordSchema(schemaJson)).asJava
    bronze
      .filter(col("schema_id") === SchemaId)
      .select(from_avro(substr(col("value"), lit(6)), schemaJson, options).as("payload"))
      .select("payload.*")
  }
  // Same debit rule as the Python account consumer.
  val DebitTypes = Seq("VYDAJ", "VYBER")

  // Spend per account in 5-minute event-time windows. The 10-minute watermark says how late
  // an event may arrive; a window is written once, when the watermark passes its end.
  def spendPerWindow(events: DataFrame): DataFrame =
    events
      .filter(col("type").isin(DebitTypes: _*))
      .select(
        col("account_id"),
        col("amount").cast("decimal(14,2)").as("amount"),
        col("created_at").cast("timestamp").as("event_time"))
      .withWatermark("event_time", "10 minutes")
      .groupBy(window(col("event_time"), "5 minutes"), col("account_id"))
      .agg(count(lit(1)).as("debit_count"), sum("amount").as("spend"))
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("account_id"),
        col("debit_count"),
        col("spend"))
  // The writer schema for SchemaId from Schema Registry. Id 2 always means the same text,
  // so jobs fetch it once at startup.
  def fetchSchema(): String = {
    val registry = sys.env.getOrElse("SCHEMA_REGISTRY_URL", "http://localhost:8085")
    Source.fromURL(s"$registry/schemas/ids/$SchemaId/schema").mkString
  }
        
  def main(args: Array[String]): Unit = {
    val schemaJson = fetchSchema()

    val spark = SparkSession.builder().appName("account-spend").getOrCreate()
    // observe() adds "skipped_rows" to every batch's progress log: rows with another schema id.
    val bronze = spark.readStream.format("delta").load(BronzeIngest.TablePath)
      .observe("skipped", count(when(col("schema_id") =!= SchemaId, 1)).as("skipped_rows"))

    spendPerWindow(decode(bronze, schemaJson)).writeStream
      .format("delta")
      .outputMode("append")
      .option("checkpointLocation", CheckpointPath)
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .start(TablePath)
      .awaitTermination()
  }
}