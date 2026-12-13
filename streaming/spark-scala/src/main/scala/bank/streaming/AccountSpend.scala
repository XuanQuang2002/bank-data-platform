package bank.streaming

import org.apache.avro.Schema
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.avro.functions.from_avro
import org.apache.spark.sql.functions.{col, lit, substr}

import scala.jdk.CollectionConverters._

object AccountSpend {
  // The only payload version this job reads (Schema Registry id 2). Other ids are skipped.
  val SchemaId = 2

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
}