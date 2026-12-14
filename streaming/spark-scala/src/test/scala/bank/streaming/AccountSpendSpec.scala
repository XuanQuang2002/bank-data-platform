package bank.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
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
  
  test("spendPerWindow counts a late event inside the watermark and drops one beyond it") {
    val spark = SparkSession.builder().master("local[1]").appName("test")
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    import spark.implicits._
    implicit val sqlContext = spark.sqlContext

    val input = MemoryStream[(Int, String, String, String)]
    val events = input.toDF().toDF("account_id", "type", "amount", "created_at")
    val query = AccountSpend.spendPerWindow(events).writeStream
      .format("memory").queryName("spend").outputMode("append").start()

    // Each call is one micro-batch. The watermark (max event time - 10 min) is used from the next batch.
    def send(time: String, typ: String, amount: String): Unit = {
      input.addData((1, typ, amount, s"2026-12-13T$time:00+00:00"))
      query.processAllAvailable()
    }
    send("10:00", "VYDAJ", "100.00")  // window 10:00-10:05
    send("10:01", "PRIJEM", "500.00") // a credit, not spend
    send("10:20", "VYBER", "1.00")    // max event time 10:20, so watermark = 10:10
    send("10:12", "VYDAJ", "20.00")   // late, but after the watermark: counted
    send("10:06", "VYDAJ", "999.00")  // before the watermark: dropped
    send("10:40", "VYDAJ", "1.00")    // watermark = 10:30, closes the windows ending by then
    send("10:41", "VYDAJ", "1.00")    // one more batch so the closed windows are written

    val rows = spark.sql("select cast(window_start as string), debit_count, cast(spend as string) from spend order by 1")
      .as[(String, Long, String)].collect().toSeq
    query.stop()
    spark.stop()

    assert(rows == Seq(
      ("2026-12-13 10:00:00", 1L, "100.00"),
      ("2026-12-13 10:10:00", 1L, "20.00"),
      ("2026-12-13 10:20:00", 1L, "1.00")))
  }
}