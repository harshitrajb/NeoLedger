
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.hadoop.fs.Path

object SparkTuningBenchmark {

  // Returns the middle value from three measurements.
  def median(times: Seq[Long]): Long =
    times.sorted.apply(times.size / 2)

  // Runs one warm-up and three measured executions.
  def benchmark(label: String)(operation: => Long): Long = {

    operation

    val times = (1 to 3).map { run =>
      val startTime = System.nanoTime()
      val result = operation
      val elapsedMs = (System.nanoTime() - startTime) / 1000000

      println(s"$label run $run: $elapsedMs ms, result: $result")

      elapsedMs
    }

    val medianTime = median(times)
    println(s"$label median: $medianTime ms")

    medianTime
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("NeoLedgerSparkTuning")
      .master("local[2]")
      .config("spark.driver.memory", "2g")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.adaptive.enabled", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      // Generate 200,000 skewed transactions.
      val skewedTransactions = spark.range(0, 200000)
        .withColumn(
          "customerId",
          when(col("id") < 180000, lit(1L))
            .otherwise(pmod(col("id"), lit(999L)) + lit(2L))
        )
        .withColumn(
          "amount",
          (col("id") % 1000).cast("double")
        )

      // Generate a small customer lookup table.
      val customers = spark.range(1, 1001)
        .select(
          col("id").alias("customerId"),
          concat(lit("Customer_"), col("id")).alias("customerName")
        )

      println("TOTAL TRANSACTIONS")
      println(skewedTransactions.count())

      // 1. Baseline aggregation with AQE enabled.
      println("\n=== BASELINE AGGREGATION: AQE ENABLED ===")

      spark.conf.set("spark.sql.adaptive.enabled", "true")

      println(
        s"AQE ENABLED: ${spark.conf.get("spark.sql.adaptive.enabled")}"
      )

      benchmark("AQE baseline") {
        skewedTransactions
          .groupBy("customerId")
          .count()
          .count()
      }

      // 2. Shuffle partitioning benchmark.
      println("\n=== PARTITIONING BENCHMARK: AQE DISABLED ===")

      spark.conf.set("spark.sql.adaptive.enabled", "false")

      Seq(2, 8, 16).foreach { partitions =>

        spark.conf.set(
          "spark.sql.shuffle.partitions",
          partitions.toString
        )

        benchmark(s"Partitions $partitions") {
          skewedTransactions
            .groupBy("customerId")
            .count()
            .count()
        }
      }

      // 3. Normal join versus broadcast join.
      println("\n=== JOIN BENCHMARK ===")

      spark.conf.set("spark.sql.shuffle.partitions", "8")
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

      benchmark("Normal join") {
        skewedTransactions
          .join(customers, Seq("customerId"))
          .count()
      }

      benchmark("Broadcast join") {
        skewedTransactions
          .join(broadcast(customers), Seq("customerId"))
          .count()
      }

      // 4. Compare AQE disabled and enabled.
      println("\n=== AQE BENCHMARK ===")

      Seq(false, true).foreach { enabled =>

        spark.conf.set(
          "spark.sql.adaptive.enabled",
          enabled.toString
        )

        println(
          s"AQE enabled: ${spark.conf.get("spark.sql.adaptive.enabled")}"
        )

        benchmark(s"AQE $enabled") {
          skewedTransactions
            .groupBy("customerId")
            .count()
            .count()
        }
      }

      // 5. Compare normal aggregation and salted aggregation.
      println("\n=== SALTING BENCHMARK ===")

      spark.conf.set("spark.sql.adaptive.enabled", "false")

      benchmark("Normal skewed aggregation") {
        skewedTransactions
          .groupBy("customerId")
          .count()
          .count()
      }

      val saltedTransactions = skewedTransactions
        .withColumn("salt", pmod(col("id"), lit(8)))

      benchmark("Salted aggregation") {
        saltedTransactions
          .groupBy("customerId", "salt")
          .count()
          .groupBy("customerId")
          .agg(sum("count"))
          .count()
      }

      // 6. Compare many small files with fewer files.
      println("\n=== SMALL FILES BENCHMARK ===")

      val basePath = "target/spark-tuning-benchmark"

      Seq(
        ("many_files", 16),
        ("fewer_files", 2)
      ).foreach { case (name, partitions) =>

        val outputPath = s"$basePath/$name"
        val output = new Path(outputPath)
        val fileSystem = output.getFileSystem(
          spark.sparkContext.hadoopConfiguration
        )

        benchmark(s"Small files: $name") {

          skewedTransactions
            .repartition(partitions)
            .write
            .mode("overwrite")
            .parquet(outputPath)

          fileSystem.listStatus(output)
            .count(status =>
              status.isFile &&
              status.getPath.getName.endsWith(".parquet")
            )
            .toLong
        }
      }

    } finally {
      spark.stop()
    }
  }
}