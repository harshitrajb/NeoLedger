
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