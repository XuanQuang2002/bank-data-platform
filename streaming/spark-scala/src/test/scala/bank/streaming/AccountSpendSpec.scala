package bank.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.avro.functions.to_avro
import org.apache.spark.sql.functions.{col, concat, lit, struct}
import org.scalatest.funsuite.AnyFunSuite

class AccountSpendSpec extends AnyFunSuite {
  // Same shape as the real schema: a nullable record with nullable fields (fewer fields here).
  val schemaJson =
    """["null",{"type":"record","name":"payload","fields":[
      |{"name":"account_id","type":["null","int"]},
      |{"name":"type","type":["null","string"]},
      |{"name":"amount","type":["null","string"]},
      |{"name":"created_at","type":["null","string"]}]}]""".stripMargin

  test("decode keeps schema id 2 and reads the Avro payload") {
    val spark = SparkSession.builder().master("local[1]").appName("test").getOrCreate()
    import spark.implicits._

    // Build a real Confluent message: header (magic 0 + schema id 2) followed by Avro bytes.
    val event = Seq((627, "VYDAJ", "18500.00", "2026-12-13T06:52:21+00:00"))
      .toDF("account_id", "type", "amount", "created_at")
    val header = lit(Array[Byte](0, 0, 0, 0, 2))
    val v2 = event.select(concat(header, to_avro(struct(col("*")), schemaJson)).as("value"), lit(2).as("schema_id"))
    // A row with another schema id; its bytes are not valid Avro, so decoding it would fail.
    val other = Seq((Array[Byte](0, 0, 0, 0, 1, 9), 1)).toDF("value", "schema_id")

    val decoded = AccountSpend.decode(v2.union(other), schemaJson)
    val rows = decoded.as[(Int, String, String, String)].collect().toSeq
    spark.stop()

    assert(decoded.columns.toSeq == Seq("account_id", "type", "amount", "created_at"))
    assert(rows == Seq((627, "VYDAJ", "18500.00", "2026-12-13T06:52:21+00:00")))
  }
}