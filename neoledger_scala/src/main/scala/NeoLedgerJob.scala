import org.apache.spark.sql.SparkSession

case class Transaction(
    transactionId: Long,
    customerId: Long,
    amount: Double,
    status: String
)

case class CustomerTotal(
    customerId: Long,
    totalAmount: Double
)

object NeoLedgerJob {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("NeoLedgerScala")
      .master("local[2]")
      .config("spark.driver.memory", "2g")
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

      val customerTotals = calculateCustomerTotals(transactions)

      customerTotals.orderBy("customerId").show(false)

    } finally {
      spark.stop()
    }
  }
  def calculateCustomerTotals(
    transactions: org.apache.spark.sql.Dataset[Transaction]
): org.apache.spark.sql.Dataset[CustomerTotal] = {
  import transactions.sparkSession.implicits._
  transactions
    .filter(_.status == "COMPLETED")
    .groupByKey(_.customerId)
    .mapGroups { (customerId: Long, rows: Iterator[Transaction]) =>
      CustomerTotal(customerId, rows.map(_.amount).sum)
    }
 }
}
