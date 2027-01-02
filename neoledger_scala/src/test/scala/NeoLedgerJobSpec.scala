import org.scalatest.funsuite.AnyFunSuite
import org.apache.spark.sql.SparkSession

class NeoLedgerJobSpec extends AnyFunSuite {

  test("completed transactions should produce correct customer totals") {

    val spark = SparkSession.builder()
      .appName("NeoLedgerTest")
      .master("local[2]")
      .config("spark.driver.memory", "2g")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {
      import spark.implicits._

      val transactions = Seq(
        Transaction(1, 101, 500.0, "COMPLETED"),
        Transaction(2, 101, 300.0, "COMPLETED"),
        Transaction(3, 102, 200.0, "PENDING"),
        Transaction(4, 102, 700.0, "COMPLETED"),
        Transaction(5, 103, 400.0, "COMPLETED")
      ).toDS()

      val results = NeoLedgerJob
        .calculateCustomerTotals(transactions)
        .collect()
        .map(row => row.customerId -> row.totalAmount)
        .toMap

      assert(results(101) == 800.0)
      assert(results(102) == 700.0)
      assert(results(103) == 400.0)

    } finally {
      spark.stop()
    }
  }
}
