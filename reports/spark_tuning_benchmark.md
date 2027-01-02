# NeoLedger — Spark Tuning Benchmark

## 1. Environment

- Spark: 4.1.1
- Scala: 2.13.17
- sbt: 1.10.7
- Java: 17.0.21.1
- Execution: local[2]
- Driver memory: 2 GB
- Dataset: 200,000 synthetic transactions
- Customer groups: 1,000
- Skew: 180,000 transactions (90%) assigned to customer 1

## 2. Methodology

Each benchmark configuration used:
- One warm-up execution.
- Three measured executions.
- Median execution time for comparison.

All measurements were collected locally. Results are specific to this
dataset and environment and should not be treated as universal Spark
performance guarantees.

## 3. Results

### Shuffle partitioning

AQE disabled.

| Shuffle partitions | Median time |
|---:|---:|
| 2 | 99 ms |
| 8 | 128 ms |
| 16 | 142 ms |

Best observed configuration: 2 partitions.

### Join strategy

| Strategy | Median time | Joined rows |
|---|---:|---:|
| Normal join | 137 ms | 200,000 |
| Broadcast join | 69 ms | 200,000 |

Broadcast join was faster in this experiment.

### Adaptive Query Execution (AQE)

| AQE configuration | Median time | Groups |
|---|---:|---:|
| Disabled | 54 ms | 1,000 |
| Enabled | 44 ms | 1,000 |

AQE was faster in this experiment.

### Salting

| Strategy | Median time | Groups |
|---|---:|---:|
| Normal aggregation | 53 ms | 1,000 |
| Salted aggregation | 57 ms | 1,000 |

Salting was slightly slower in this experiment.

### Small files

| Output configuration | Parquet files | Median write time |
|---|---:|---:|
| Many files | 16 | 601 ms |
| Fewer files | 2 | 228 ms |

Writing fewer files was faster in this experiment.

## 4. Conclusions

For this local synthetic workload:

1. Two shuffle partitions produced the lowest aggregation time.
2. Explicit broadcast join was faster than the normal join.
3. AQE enabled produced a lower median aggregation time.
4. Salting did not improve aggregation performance.
5. Writing two Parquet files was faster than writing sixteen.

These observations are workload-specific. JVM warm-up, caching, local
execution and measurement variability can influence short benchmark runs.
Further testing on larger datasets would be needed before making production
tuning decisions.

## 5. Reproducibility

Benchmark implementation:
`neoledger_scala/src/main/scala/SparkTuningBenchmark.scala`

Run command:

```bash
sbt "runMain SparkTuningBenchmark"
```
