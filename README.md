# NeoLedger — Banking Analytics Data Platform

A portfolio data engineering project building an end-to-end banking analytics pipeline using synthetic customer and transaction data and publicly available ECB exchange rates.

## Objective

**What happened in the bank, and can we trust the numbers?**

NeoLedger demonstrates how raw banking data can be ingested, transformed, validated, reconciled and modelled into analytics-ready datasets.

## Architecture

The project follows a medallion architecture with Bronze, Silver and Gold data layers.

See [System Architecture](docs/architecture.md).

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python 3.12, SQL |
| Big Data | Apache Spark, PySpark |
| Storage | Delta Lake |
| Data Modelling | dbt Core, dbt Databricks, dbt Snowflake |
| Data Warehouses | Databricks, Snowflake |
| Cloud | Microsoft Azure |
| Cloud Storage | Azure Data Lake Storage Gen2 |
| Orchestration / Ingestion | Azure Data Factory |
| Security | Azure Key Vault, Azure Identity |
| Infrastructure as Code | Terraform |
| Testing | pytest, Great Expectations |
| Code Quality | Ruff |
| CI/CD | GitHub Actions |
| Version Control | Git, GitHub |
| Data Generation | Faker |
| External Data | ECB Exchange Rate API |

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

The same dbt project runs against both Databricks and Snowflake.

| Validation | Databricks | Snowflake |
|---|---|---|
| Models | 4 | 4 |
| Data tests | 15 passed | 15 passed |
| Customer snapshot | Configured | 100 rows snapshotted |
| Documentation | Generated | Generated |

Snowflake uses a separate dbt target. Databricks remains the default target.

The Snowflake Gold input table was loaded from the 432-row Databricks Gold export.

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

Activate the project's Python virtual environment and run:

```bash
ruff check src tests
PYTHONPATH=src pytest -v
terraform -chdir=infra/azure fmt -check -recursive
```

## Security

- Uses synthetic or publicly available datasets only.
- Does not contain real banking customer information.
- Local environment files must remain outside source control.
- Azure credentials must not be committed to GitHub.
- Terraform state files are excluded from Git.
- Cloud resources must be managed with cost awareness.

## Repository Structure

```text
NeoLedger/
├── .github/
│   └── workflows/
│       └── ci.yml
├── data/
├── docs/
│   ├── architecture.md
│   └── decisions/
├── infra/
│   └── azure/
├── neoledger_dbt/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   ├── snapshots/
│   └── tests/
├── reports/
├── src/
├── tests/
├── requirements.txt
└── README.md
```

## Project Status

NeoLedger has implemented an end-to-end banking analytics pipeline across Python, PySpark, Delta Lake, Azure, Databricks, Snowflake, dbt, Docker, Airflow and CI/CD.

Further planned development includes Hadoop/Hive, Scala Spark development and performance tuning.

**Project Goal:** Build a reliable, reproducible and explainable banking analytics data platform.