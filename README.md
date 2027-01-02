

# NeoLedger — Banking Analytics Data Platform

A portfolio data engineering project building an end-to-end banking analytics pipeline using synthetic customer and transaction data and publicly available ECB exchange rates.

## Objective

**What happened in the bank, and can we trust the numbers?**

NeoLedger demonstrates how raw banking data can be ingested, transformed, validated, reconciled and modelled into analytics-ready datasets.

## Architecture

The project follows a medallion architecture with Bronze, Silver and Gold data layers, supported by data quality validation, orchestration, cloud infrastructure and analytical modelling.

See [System Architecture](docs/architecture.md).

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python 3.12, Scala 2.13, SQL |
| Big Data | Apache Spark 4.1.1, PySpark |
| Distributed Storage and Processing | Hadoop HDFS, YARN, MapReduce |
| SQL Processing | Apache Hive, HiveQL |
| Storage | Delta Lake, Parquet, ORC |
| Data Modelling | dbt Core, dbt Databricks, dbt Snowflake |
| Data Warehouses | Databricks, Snowflake |
| Cloud | Microsoft Azure |
| Cloud Storage | Azure Data Lake Storage Gen2 |
| Orchestration / Ingestion | Apache Airflow, Azure Data Factory |
| Security | Azure Key Vault, Azure Identity |
| Infrastructure as Code | Terraform |
| Testing | pytest, Great Expectations, ScalaTest |
| Code Quality | Ruff |
| CI/CD | GitHub Actions |
| Build Tool | sbt |
| Version Control | Git, GitHub |
| Data Generation | Faker |
| External Data | ECB Exchange Rate API |
| Containerisation | Docker |

## Data Pipeline

The pipeline uses the Bronze, Silver and Gold medallion architecture.

### Bronze — Raw Data

- Generates synthetic customer and transaction datasets using Python and Faker.
- Ingests publicly available ECB exchange-rate data.
- Stores source datasets in Delta format.
- Supports Azure Data Factory ingestion into Azure storage.

### Silver — Cleaned and Validated Data

- Applies data quality validation.
- Handles invalid records through quarantine logic.
- Prepares cleaned customer, transaction and exchange-rate datasets.
- **PII protection:** Removes synthetic customer email addresses from the Silver customer table before storage. This is column removal, not field masking.

### Gold — Analytics-ready Data

- Produces aggregated banking analytics.
- Creates customer-level summary datasets.
- Provides transformed datasets for downstream analytical modelling.

## Data Quality and Reconciliation

Data reliability is a core objective of NeoLedger.

Implemented validation and reconciliation include:

- Customer and transaction data quality checks.
- Invalid-record quarantine.
- Row-count reconciliation.
- Hash-total reconciliation.
- Transaction amount reconciliation.
- Automated Python tests.

### Verified Reconciliation Results

| Dataset | Local Records | Azure Records | Status |
|---|---:|---:|---|
| Customers | 100 | 100 | MATCH |
| Transactions | 1,000 | 1,000 | MATCH |
| Exchange Rates | 40 | 40 | MATCH |

All three dataset hash totals matched.

Transaction amount reconciliation:

`2,447,912.38 — MATCH`

Note: Hash totals are consistency checks, not mathematical proof of row-by-row identity. Transaction amount reconciliation combines multiple currencies and is used for comparison rather than financial reporting.

Reconciliation output: `reports/bronze_reconciliation.csv`

## dbt — Analytical Modelling

The `neoledger_dbt/` directory contains the dbt project.

Implemented models include:

- Customer staging model.
- Customer dimension.
- Currency dimension.
- Customer-currency fact model.

Additional implementation:

- Schema-based data tests.
- Custom SQL data quality tests.
- Customer dimension snapshot configuration.

See [dbt Project Documentation](neoledger_dbt/README.md).

### Cross-Warehouse Execution

The dbt project includes configurations for Databricks and Snowflake.

| Validation | Databricks | Snowflake |
|---|---|---|
| Models | 4 configured | 4 |
| Data tests | Configured | 15 passed |
| Customer snapshot | Configured | 100 rows snapshotted |
| Documentation | Configured | Generated |

Snowflake uses a separate dbt target. Databricks remains the default target.

The Snowflake validation used a 432-row Gold customer summary CSV input. Its provenance from a live Databricks export has not been established.

Note: Live execution against a Databricks warehouse has not yet been established by the documented CI checks. The Snowflake validation results are separate from Databricks live execution.

## Hadoop and Hive

NeoLedger includes a local Hadoop and Hive environment to demonstrate distributed storage, processing and SQL-based analytics.

Implemented components:

- Hadoop Distributed File System (HDFS).
- Yet Another Resource Negotiator (YARN).
- MapReduce WordCount execution.
- Apache Hive and HiveQL.
- Hive Metastore.
- ORC storage format.
- Partitioning and bucketing.
- Hive-to-Delta data migration.

A set of 100 Hive ORC customer records was migrated into Delta Lake.

**Hive-to-Delta record-count parity: MATCH.**

## Scala and Spark Performance Tuning

The `neoledger_scala/` module demonstrates Scala-based Apache Spark development and local performance benchmarking.

Technology stack:

- Scala 2.13.17.
- Apache Spark 4.1.1.
- sbt 1.10.7.
- ScalaTest 3.2.20.
- Java 17.

### Scala Dataset API

Implemented a transaction aggregation job using the Spark Dataset API.

The job:

- Processes transaction records.
- Filters completed transactions.
- Groups transactions by customer.
- Calculates customer-level transaction totals.

ScalaTest validates the expected customer transaction totals.

**Test result: 1 test passed.**

JAR packaging was also verified successfully.

### Spark Tuning Benchmarks

A synthetic dataset containing 200,000 transactions was used for local performance experiments. The workload included 90% key skew.

The following techniques were benchmarked:

- Shuffle partitioning: 2, 8 and 16 partitions.
- Normal joins versus broadcast joins.
- Adaptive Query Execution (AQE) enabled versus disabled.
- Normal aggregation versus salted aggregation.
- Parquet output with 16 versus 2 partitions.

Selected measured median results:

| Experiment | Configuration | Median |
|---|---|---:|
| Shuffle partitioning | 2 partitions | 99 ms |
| Shuffle partitioning | 8 partitions | 128 ms |
| Shuffle partitioning | 16 partitions | 142 ms |
| Join strategy | Normal join | 137 ms |
| Join strategy | Broadcast join | 69 ms |
| AQE | Disabled | 54 ms |
| AQE | Enabled | 44 ms |
| Skew handling | Normal aggregation | 53 ms |
| Skew handling | Salted aggregation | 57 ms |
| Parquet output | 16 files | 601 ms |
| Parquet output | 2 files | 228 ms |

These are local benchmark observations, not universal performance guarantees. Results depend on the workload, execution environment and Spark configuration.

See [Scala Module Documentation](neoledger_scala/README.md) and [Spark Tuning Benchmark Report](reports/spark_tuning_benchmark.md).

## Azure Infrastructure

Azure infrastructure is managed using Terraform.

The project includes configuration for:

- Azure Resource Group.
- Azure Data Lake Storage Gen2.
- Azure Data Factory.
- Azure Key Vault.
- Azure role assignments.

Terraform configuration is maintained in `infra/azure/`.

Infrastructure validation is performed without deploying resources in CI.

Some infrastructure security and integration work remains pending.

## CI/CD — GitHub Actions

GitHub Actions automatically validates the project on pushes and pull requests targeting `main`.

Current workflow jobs:

| Job | Validation |
|---|---|
| Python | Ruff linting and pytest |
| dbt | Project parsing |
| Terraform | Formatting, initialization and validation |

The dbt CI job uses temporary placeholder credentials and does not connect to a Databricks warehouse.

Terraform CI does not deploy Azure infrastructure.

## Running Tests Locally

### Python

Activate the project's Python virtual environment and run:

```bash
ruff check src tests
PYTHONPATH=src pytest -v
```

### Scala

Navigate to the Scala module:

```bash
cd neoledger_scala
```

Run the tests:

```bash
sbt test
```

Compile and package:

```bash
sbt clean compile test package
```

Run the Spark tuning benchmark:

```bash
sbt "runMain SparkTuningBenchmark"
```

### Terraform

From the repository root:

```bash
terraform -chdir=infra/azure fmt -check -recursive
terraform -chdir=infra/azure validate
```

## Security

- Uses synthetic or publicly available datasets only.
- Does not contain real banking customer information.
- Local environment files must remain outside source control.
- Azure credentials must not be committed to GitHub.
- Terraform state files are excluded from Git.
- Cloud resources must be managed with cost awareness.
- CI validation does not imply infrastructure deployment.
- No new paid cloud resources should be created without reviewing potential costs.

## Repository Structure

```text
NeoLedger/
├── .github/
│   └── workflows/
│       └── ci.yml
├── dags/
│   └── neoledger_etl_dag.py
├── data/
│   └── raw/
├── docs/
│   ├── architecture.md
│   └── decisions/
│       └── ADR-001.md
├── infra/
│   └── azure/
├── neoledger_dbt/
│   ├── analyses/
│   ├── macros/
│   ├── models/
│   ├── snapshots/
│   ├── tests/
│   ├── dbt_project.yml
│   └── README.md
├── neoledger_scala/
│   ├── project/
│   ├── src/
│   │   ├── main/
│   │   │   └── scala/
│   │   └── test/
│   │       └── scala/
│   ├── build.sbt
│   └── README.md
├── reports/
│   └── spark_tuning_benchmark.md
├── scripts/
├── src/
├── tests/
├── Dockerfile
├── .dockerignore
├── .gitignore
├── requirements.txt
├── run_pipeline.sh
└── progress.txt
```

## Project Status

NeoLedger has implemented its core banking analytics pipeline and extended it with Hadoop/Hive integration, Scala Spark development and local Spark performance benchmarking.

The project demonstrates data ingestion, transformation, validation, reconciliation, orchestration, analytical modelling, distributed processing and performance experimentation.

Remaining work includes:

- Completing Azure infrastructure security and Terraform state management.
- Establishing and validating live Databricks/dbt execution.
- Completing final repository and CI/CD verification.
- Improving documentation and reproducibility.

**Project Goal:** Build a reliable, reproducible and explainable banking analytics data platform.