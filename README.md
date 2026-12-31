# NeoLedger

A banking analytics data engineering project built with synthetic customer and transaction data and ECB exchange rates.

## Objective

Build a reliable data pipeline that answers:

**What happened in the bank, and can we trust the numbers?**

## Architecture

See [Architecture](docs/architecture.md).

## Technology Stack

- Python 3.12
- PySpark and Delta Lake
- SQL and dbt
- Databricks Free Edition
- Azure Data Lake Storage Gen2
- Azure Data Factory and Key Vault
- Terraform
- Docker and Apache Airflow
- pytest and GitHub Actions

## Pipeline

The project implements a Bronze, Silver and Gold data flow:

- **Bronze:** ingested source data.
- **Silver:** cleaned and validated data.
- **Gold:** aggregated banking analytics.

Synthetic customers and transactions are generated with Python and Faker. ECB exchange rates are ingested from the ECB API.

## Data Quality and Reconciliation

The project includes validation and quarantine logic, row-count reconciliation and hash-based reconciliation.

Automated tests cover customer and transaction validation, exchange-rate quality and hash reconciliation.

Run the tests locally:

```bash
PYTHONPATH=src pytest -v
```

## dbt

The `neoledger_dbt/` directory contains dbt models for staging and marts, including customer and currency dimensions, an incremental customer-currency fact model, tests and a customer snapshot.

See [dbt README](neoledger_dbt/README.md).

## CI

GitHub Actions runs the Python test suite on pushes and pull requests targeting `main`.

## Security

- Uses synthetic or public data only.
- Secrets are stored outside source control in environment files or Azure Key Vault.
- Local `.env` files must not be committed.

## Project Status

This is a portfolio and learning project. Cloud services and warehouse features are subject to their respective free-tier quotas and availability.

## Repository Structure

```text
NeoLedger/
├── .github/workflows/ci.yml
├── dags/
├── docs/
│   ├── architecture.md
│   └── decisions/
├── infra/
├── neoledger_dbt/
├── reports/
├── scripts/
├── src/
├── tests/
├── Dockerfile
├── requirements.txt
└── run_pipeline.sh
```
