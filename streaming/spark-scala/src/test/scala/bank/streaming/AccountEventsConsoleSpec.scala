package bank.streaming

import java.sql.Timestamp

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class AccountEventsConsoleSpec extends AnyFunSuite {
  test("describe keeps the Kafka metadata and the value size") {
    val spark = SparkSession.builder().master("local[1]").appName("test").getOrCreate()
    import spark.implicits._

    // Same column names and types as the Kafka source; the value is 7 made-up bytes.
    val kafka = Seq(
      ("42".getBytes, Array[Byte](0, 0, 0, 0, 2, 10, 20), 1, 7L, Timestamp.valueOf("2026-12-11 10:00:00"))
    ).toDF("key", "value", "partition", "offset", "timestamp")

    val row = AccountEventsConsole.describe(kafka).collect().head
    spark.stop()

    assert(row.getAs[String]("account_id") == "42")
    assert(row.getAs[Int]("partition") == 1)
    assert(row.getAs[Long]("offset") == 7L)
    assert(row.getAs[Int]("value_bytes") == 7)
  }
}