# NeoLedger Architecture

## 1. Overview

NeoLedger is a banking analytics data engineering project designed to demonstrate reliable data ingestion, transformation, validation, reconciliation and analytical modelling.

The project uses synthetic customer and transaction data alongside publicly available European Central Bank (ECB) exchange rates.

Its central objective is:

**What happened in the bank, and can we trust the numbers?**

The architecture follows a Medallion Lakehouse pattern with Bronze, Silver and Gold data layers.

## 2. Architecture Diagram

```mermaid
flowchart TD
    subgraph SOURCES["1. Data Sources"]
        A["Python + Faker<br/>Synthetic Customers"]
        B["Python + Faker<br/>Synthetic Transactions"]
        C["ECB API<br/>Exchange Rates"]
    end

    subgraph INGESTION["2. Data Ingestion"]
        D["Python Data Generation and Ingestion"]
        E["Azure Data Factory<br/>Copy Pipeline"]
    end

    subgraph STORAGE["3. Cloud Storage"]
        F["Azure Data Lake Storage Gen2"]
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
        P --> Q
        Q --> R
        Q --> S
        R --> T
        S --> T
    end

    subgraph INFRA["7. Infrastructure and Security"]
        U["Terraform"]
        V["Azure Resource Group"]
        W["ADLS Gen2 / Data Factory"]
        X["Azure Key Vault"]
        U --> V
        V --> W
        V --> X
    end

    subgraph CICD["8. Continuous Integration"]
        Y["GitHub Actions"]
        Z["Python: Ruff + pytest"]
        AA["dbt: Project Parse"]
        AB["Terraform: Format + Validate"]
        Y --> Z
        Y --> AA
        Y --> AB
    end

    A --> D
    B --> D
    C --> D
    D --> E
    E --> F
    F --> G

    G --> J
    J --> H
    G --> L

    I --> P
```

## 3. Architecture Components

### 3.1 Data Sources

The project uses three primary data sources:

- **Customers:** Synthetic customer records generated using Python and Faker.
- **Transactions:** Synthetic banking transaction records generated using Python and Faker.
- **Exchange Rates:** Public exchange-rate data retrieved from the ECB API.

No real banking customer data or employer data is used.

### 3.2 Data Ingestion

Python handles synthetic data generation and external API ingestion.

Azure Data Factory provides a cloud-based ingestion pipeline to transfer source datasets into Azure Data Lake Storage Gen2.

### 3.3 Cloud Storage

Azure Data Lake Storage Gen2 provides cloud storage for the project datasets.

The lakehouse follows the Bronze, Silver and Gold medallion architecture using Delta Lake.

### 3.4 Medallion Lakehouse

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

The project uses dbt Core with the Databricks adapter.

The intended execution target is Databricks SQL. CI validates the dbt project structure without connecting to a live warehouse.

### 3.7 Infrastructure as Code

Terraform manages the Azure infrastructure configuration.

Configured resources include:

- Azure Resource Group.
- Azure Data Lake Storage Gen2.
- Azure Data Factory.
- Azure Key Vault.
- Azure role assignments.

Terraform configuration is maintained in `infra/azure/`.

Infrastructure validation is performed through formatting and configuration checks without deploying resources in CI.

### 3.8 Continuous Integration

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

## 5. Future Extensions

The following capabilities are planned extensions and are not represented as completed implementations:

- Bash-based ETL execution, logging and scheduling.
- Apache Airflow DAG orchestration.
- Docker containerisation.
- Hadoop and Hive integration.
- Scala-based Spark development.
- Spark performance benchmarking and tuning.
- Advanced Slowly Changing Dimension Type 2 implementation.
- Expanded CI/CD automation.

## 6. Design Principles

NeoLedger follows these principles:

1. **Data reliability:** Validate and reconcile data before trusting analytical outputs.
2. **Separation of concerns:** Keep ingestion, processing, storage and modelling logically separated.
3. **Reproducibility:** Use version control, automated tests and infrastructure as code.
4. **Security:** Never expose credentials or real customer information.
5. **Cost awareness:** Prefer free-tier services and lightweight local execution where possible.
6. **Transparency:** Clearly distinguish implemented capabilities from planned extensions.

## 7. Core Objective

NeoLedger aims to demonstrate that a banking analytics pipeline should not only transform raw data into useful information, but also establish evidence that the resulting numbers are consistent and trustworthy.