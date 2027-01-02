
# NeoLedger Scala and Spark Tuning

## Overview

This module demonstrates Apache Spark Dataset API development and local Spark performance benchmarking using Scala.

## Technology Stack

- Scala 2.13.17
- Apache Spark 4.1.1
- sbt 1.10.7
- ScalaTest 3.2.20
- Java 17

## Scala Dataset API Job

`src/main/scala/NeoLedgerJob.scala`

Aggregates completed transactions by customer using the Spark Dataset API.

## Tests

`src/test/scala/NeoLedgerJobSpec.scala`

Tests customer transaction totals using ScalaTest.

Run tests:

```bash
sbt test
```

## Spark Tuning Benchmarks

`src/main/scala/SparkTuningBenchmark.scala`

Benchmarks:

- Shuffle partitioning
- Normal and broadcast joins
- Adaptive Query Execution (AQE)
- Salting for skewed data
- Parquet small-file generation

Run benchmark:

```bash
sbt "runMain SparkTuningBenchmark"
```

## Benchmark Results

See the main project report:

`../reports/spark_tuning_benchmark.md`

All benchmarks use synthetic data and local Spark execution. Results are workload-specific and are not production guarantees.

## Build

Compile:

```bash
sbt compile
```

Package:

```bash
sbt package
```

## Run the Packaged JAR

After packaging, run the application from the NeoLedger root directory:

```bash
spark-submit \
  --class NeoLedgerJob \
  --master 'local[2]' \
  neoledger_scala/target/scala-2.13/neoledger-scala_2.13-1.0.0.jar
```

Expected output:

| Customer ID | Total Amount |
|---:|---:|
| 101 | 800.0 |
| 102 | 700.0 |
| 103 | 400.0 |

This application JAR uses the Spark runtime supplied by the local PySpark installation; it is not a standalone fat JAR.