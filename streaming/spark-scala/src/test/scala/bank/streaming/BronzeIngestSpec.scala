package bank.streaming

import java.sql.Timestamp

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class BronzeIngestSpec extends AnyFunSuite {
  test("toBronze keeps the Kafka fields and reads the schema id from the Confluent header") {
    val spark = SparkSession.builder().master("local[1]").appName("test").getOrCreate()
    import spark.implicits._

    // Same columns as the Kafka source. The values are made up: magic byte 0,
    // a 4-byte schema id (2, then 260 = 0x00000104 to check the byte order), then Avro bytes.
    val ts = Timestamp.valueOf("2026-12-13 10:00:00")
    val kafka = Seq(
      ("42".getBytes, Array[Byte](0, 0, 0, 0, 2, 10, 20), Seq(("id", "a1".getBytes)), "t", 1, 7L, ts),
      ("43".getBytes, Array[Byte](0, 0, 0, 1, 4, 30), Seq(("id", "b2".getBytes)), "t", 2, 8L, ts)
    ).toDF("key", "value", "headers", "topic", "partition", "offset", "timestamp")

    val bronze = BronzeIngest.toBronze(kafka)
    val rows = bronze.orderBy("offset").collect()
    spark.stop()

    val expectedColumns =
      Seq("key", "value", "headers", "topic", "partition", "offset", "kafka_timestamp", "schema_id")
    assert(bronze.columns.toSeq == expectedColumns)
    assert(rows.map(_.getAs[Int]("schema_id")).toSeq == Seq(2, 260))
    assert(rows.head.getAs[String]("key") == "42")
    assert(rows.head.getAs[Array[Byte]]("value").toSeq == Seq[Byte](0, 0, 0, 0, 2, 10, 20))
    assert(rows.head.getAs[Long]("offset") == 7L)
    assert(rows.head.getAs[Timestamp]("kafka_timestamp") == ts)
  }
}