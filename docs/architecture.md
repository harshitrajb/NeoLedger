

# NeoLedger Architecture

## 1. Overview

NeoLedger is a banking analytics data engineering project designed to demonstrate reliable data ingestion, transformation, validation, reconciliation and analytical modelling.

The project uses synthetic customer and transaction data alongside publicly available European Central Bank (ECB) exchange rates.

Its central objective is:

**What happened in the bank, and can we trust the numbers?**

The architecture follows a Medallion Lakehouse pattern with Bronze, Silver and Gold data layers, complemented by distributed processing, analytical modelling, orchestration, infrastructure automation and performance benchmarking.

## 2. Architecture Diagram

```mermaid
flowchart TD
    subgraph SOURCES["1. Data Sources"]
        A["Python + Faker<br/>Synthetic Customers"]
        B["Python + Faker<br/>Synthetic Transactions"]
        C["ECB API<br/>Exchange Rates"]
    end

    subgraph INGESTION["2. Data Ingestion and Orchestration"]
        D["Python Data Generation and Ingestion"]
        E["Azure Data Factory<br/>Copy Pipeline"]
        AF["Apache Airflow<br/>DAG Orchestration"]
        DO["Docker<br/>Containerised ETL"]
    end

    subgraph STORAGE["3. Storage and Distributed Processing"]
        F["Azure Data Lake Storage Gen2"]
        HD["Hadoop HDFS"]
        YARN["YARN"]
        MR["MapReduce"]
        HIVE["Apache Hive<br/>HiveQL / ORC"]
        HD --> YARN
        YARN --> MR
        HD --> HIVE
    end

    subgraph LAKEHOUSE["4. Medallion Lakehouse"]
        G["BRONZE<br/>Raw Source Data"]
        H["SILVER<br/>Cleaned and Validated Data"]
        I["GOLD<br/>Aggregated Analytics"]
        G --> H
        H --> I
    end

    subgraph TRUST["5. Data Quality and Reconciliation"]
        J["Data Quality Validation"]
        K["Quarantine Invalid Records"]
        L["Row Count Reconciliation"]
        N["Hash and Amount Reconciliation"]
        O["CSV Reconciliation Report"]
        J --> K
        L --> N
        N --> O
    end

    subgraph ANALYTICS["6. Analytical Modelling"]
        P["Databricks SQL"]
        Q["dbt Staging Models"]
        R["Customer Dimension"]
        S["Currency Dimension"]
        T["Customer-Currency Fact"]
        SN["Snowflake Target"]
        P --> Q
        Q --> R
        Q --> S
        R --> T
        S --> T
        Q -. "Separate target configuration" .-> SN
    end

    subgraph SCALA["7. Scala and Spark Development"]
        SC["Scala Dataset API Job"]
        ST["ScalaTest"]
        JAR["Packaged JAR"]
        SC --> ST
        SC --> JAR
        BENCH["Spark Tuning Benchmarks<br/>Shuffle / Broadcast / AQE / Salting / Parquet"]
    end

    subgraph INFRA["8. Infrastructure and Security"]
        U["Terraform"]
        V["Azure Resource Group"]
        W["ADLS Gen2 / Data Factory"]
        X["Azure Key Vault"]
        U --> V
        V --> W
        V --> X
    end

    subgraph CICD["9. Continuous Integration"]
        GH["GitHub Actions"]
        PY["Python: Ruff + pytest"]
        DB["dbt: Project Parse"]
        TF["Terraform: Format + Validate"]
        GH --> PY
        GH --> DB
        GH --> TF
    end

    A --> D
    B --> D
    C --> D
    D --> E
    E --> F
    F --> G

    AF -. "Schedules and monitors" .-> DO
    DO -. "Executes ETL" .-> D

    G --> J
    J --> H
    G --> L

    I --> P
    HIVE -. "100 customer records migrated" .-> G

    I -. "Synthetic benchmark workload" .-> SC
    I -. "Synthetic benchmark workload" .-> BENCH
```

The diagram represents the implemented components and their logical relationships. Dashed connections indicate supporting integrations or separate execution paths rather than a fully automated production deployment.

## 3. Architecture Components

### 3.1 Data Sources

The project uses three primary data sources:

- **Customers:** Synthetic customer records generated using Python and Faker.
- **Transactions:** Synthetic banking transaction records generated using Python and Faker.
- **Exchange Rates:** Public exchange-rate data retrieved from the ECB API.

No real banking customer data or employer data is used.

### 3.2 Data Ingestion and Orchestration

Python handles synthetic data generation and external API ingestion.

Azure Data Factory provides a cloud-based ingestion pipeline to transfer source datasets into Azure Data Lake Storage Gen2.

Apache Airflow provides workflow orchestration through a DAG with:

- Daily scheduling.
- Task dependencies.
- Bash sensor.
- Retry configuration.
- Failure callback.

Docker provides a containerised execution environment for the ETL application.

### 3.3 Storage and Distributed Processing

**Azure Data Lake Storage Gen2**

Provides cloud storage for the project datasets and supports the lakehouse implementation.

**Hadoop**

The local Hadoop environment demonstrates distributed storage and processing through:

- Hadoop Distributed File System (HDFS).
- Yet Another Resource Negotiator (YARN).
- MapReduce execution.

**Apache Hive**

Hive provides SQL-based access to distributed data.

Implemented functionality includes:

- Hive Metastore.
- HiveQL.
- ORC storage format.
- Partitioning and bucketing.

A set of 100 Hive ORC customer records was migrated into Delta Lake.

**Hive-to-Delta record-count parity: MATCH.**

### 3.4 Medallion Lakehouse

The lakehouse follows the Bronze, Silver and Gold medallion architecture using Delta Lake.

**Bronze Layer — Raw Data**

- Stores ingested source datasets.
- Preserves source-level information.
- Supports downstream processing and validation.

**Silver Layer — Cleaned Data**

- Applies data quality checks.
- Validates customer and transaction records.
- Handles invalid records through quarantine logic.
- Produces cleaned datasets for analytical processing.

**Gold Layer — Analytics**

- Contains aggregated banking analytics.
- Produces customer-level summary datasets.
- Provides transformed data for downstream analytical modelling.

### 3.5 Data Quality and Reconciliation

Data reliability is a core component of NeoLedger.

Implemented validation and reconciliation mechanisms include:

- Customer and transaction data quality checks.
- Invalid-record quarantine.
- Row-count reconciliation between local and Azure datasets.
- Hash-total reconciliation.
- Transaction amount reconciliation.
- CSV reconciliation reporting.
- Automated Python tests.

The reconciliation process compares corresponding datasets to identify inconsistencies between local and cloud storage.

Hash totals are consistency checks and are not mathematical proof of row-by-row identity.

Transaction amount reconciliation combines multiple currencies and is used for comparison rather than financial reporting.

### 3.6 Analytical Modelling — dbt

The `neoledger_dbt/` directory contains the dbt analytical modelling project.

Implemented models include:

- Customer staging model.
- Customer dimension.
- Currency dimension.
- Customer-currency fact model.

Additional dbt functionality includes:

- Schema-based model tests.
- Custom SQL data quality tests.
- Customer dimension snapshot configuration.

The project uses dbt Core with Databricks and Snowflake adapter configurations.

Snowflake validation has been performed separately, including model execution and data tests.

Databricks remains the default target configuration. Live execution against a Databricks warehouse has not yet been established by the documented CI checks.

### 3.7 Scala and Spark Development

The `neoledger_scala/` directory contains the Scala-based Spark development module.

Technology stack:

- Scala 2.13.17.
- Apache Spark 4.1.1.
- sbt 1.10.7.
- ScalaTest 3.2.20.
- Java 17.

The Scala Dataset API job:

- Processes transaction records.
- Filters completed transactions.
- Groups transactions by customer.
- Calculates customer-level transaction totals.

ScalaTest validates the expected customer transaction totals.

**Test result: 1 test passed.**

JAR packaging was also successfully verified.

### 3.8 Spark Performance Benchmarking

Local Spark performance experiments were conducted using 200,000 synthetic transactions, with 90% key skew.

The following techniques were benchmarked:

- Shuffle partitioning with 2, 8 and 16 partitions.
- Normal joins versus broadcast joins.
- Adaptive Query Execution (AQE) enabled versus disabled.
- Normal aggregation versus salted aggregation.
- Parquet output using 16 versus 2 partitions.

Selected measured median results:

| Experiment | Configuration | Median |
|---|---|---:|
| Shuffle partitioning | 2 partitions | 54 ms |
| Shuffle partitioning | 8 partitions | 74 ms |
| Shuffle partitioning | 16 partitions | 96 ms |
| Join strategy | Normal join | 152 ms |
| Join strategy | Broadcast join | 79 ms |
| AQE | Disabled | 79 ms |
| AQE | Enabled | 60 ms |
| Skew handling | Normal aggregation | 59 ms |
| Skew handling | Salted aggregation | 56 ms |
| Parquet output | 16 files | 520 ms |
| Parquet output | 2 files | 171 ms |

These results are specific to the local execution environment and benchmark workload. They should not be treated as universal performance guarantees.

Full results and methodology are documented in `reports/spark_tuning_benchmark.md`.

### 3.9 Infrastructure as Code

Terraform manages the Azure infrastructure configuration.

Configured resources include:

- Azure Resource Group.
- Azure Data Lake Storage Gen2.
- Azure Data Factory.
- Azure Key Vault.
- Azure role assignments.

Terraform configuration is maintained in `infra/azure/`.

Infrastructure validation is performed through formatting and configuration checks without deploying resources in CI.

Terraform state protection and further infrastructure security work remain pending.

### 3.10 Continuous Integration

GitHub Actions automates project validation on pushes and pull requests targeting the `main` branch.

The workflow contains three independent jobs:

| Job | Responsibilities |
|---|---|
| Python | Ruff linting and pytest execution |
| dbt | dbt project parsing |
| Terraform | Formatting, initialization and configuration validation |

The CI pipeline does not deploy Azure infrastructure or execute transformations against a live Databricks warehouse.

## 4. Security and Data Governance

Security considerations include:

- Synthetic and publicly available datasets only.
- Environment files excluded from source control.
- Azure credentials kept outside Git.
- Terraform state files excluded from source control.
- Azure Key Vault configured for secret management.
- Role-based access configuration for Azure resources.
- Cost-aware cloud resource management.

Further Azure security and governance work, including Databricks Unity Catalog and lineage validation, remains pending.

## 5. Future Extensions

The following capabilities are planned extensions or remaining development work and are not represented as completed implementations:

- Terraform state protection and import of existing Azure resources.
- Completion of Azure Key Vault integration and security configuration.
- Databricks Unity Catalog and lineage validation.
- Live Databricks warehouse execution and dbt model validation.
- Advanced Slowly Changing Dimension Type 2 implementation.
- Expanded CI/CD automation and final repository verification.
- Additional Spark performance experiments on larger workloads.

## 6. Design Principles

NeoLedger follows these principles:

1. **Data reliability:** Validate and reconcile data before trusting analytical outputs.
2. **Separation of concerns:** Keep ingestion, processing, storage and modelling logically separated.
3. **Reproducibility:** Use version control, automated tests and infrastructure as code.
4. **Security:** Never expose credentials or real customer information.
5. **Cost awareness:** Prefer free-tier services and lightweight local execution where possible.
6. **Transparency:** Clearly distinguish implemented capabilities from planned extensions.
7. **Performance awareness:** Measure execution behaviour before making optimisation decisions.

## 7. Core Objective

NeoLedger aims to demonstrate that a banking analytics pipeline should not only transform raw data into useful information, but also establish evidence that the resulting numbers are consistent and trustworthy.