package bank.streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.avro.functions.from_avro
import org.apache.spark.sql.functions.{col, lit, substr}

object AccountSpend {
  // The only payload version this job reads (Schema Registry id 2). Other ids are skipped.
  val SchemaId = 2

  // A bronze value is a 5-byte Confluent header followed by Avro bytes.
  // Drop the header (Avro starts at byte 6), then decode with the writer schema.
  def decode(bronze: DataFrame, schemaJson: String): DataFrame =
    bronze
      .filter(col("schema_id") === SchemaId)
      .select(from_avro(substr(col("value"), lit(6)), schemaJson).as("payload"))
      .select("payload.*")
}