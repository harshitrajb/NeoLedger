# NeoLedger Architecture

```mermaid
flowchart TD
    A[Python and Faker<br/>Synthetic customers and transactions]
    B[ECB API<br/>Exchange rates]
    C[Azure Data Factory<br/>Ingestion]
    D[Azure Data Lake Storage Gen2<br/>Raw and Bronze]
    E[PySpark ETL]
    F[Delta Lake<br/>Silver]
    G[Delta Lake<br/>Gold]
    H[Databricks SQL]
    I[dbt staging and marts]
    J[Dimensions and incremental fact]
    K[Quality checks and reconciliation]
    L[pytest]
    M[GitHub Actions]

    A --> C
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    H --> I
    I --> J
    E --> K
    K --> L
    L --> M
```

## Components

- **Sources:** synthetic customer and transaction data, plus ECB exchange rates.
- **Ingestion:** Python ingestion and Azure Data Factory copy pipeline.
- **Storage:** Azure Data Lake Storage Gen2.
- **Processing:** PySpark and Delta Lake medallion layers.
- **Warehouse transformations:** dbt staging and marts on Databricks SQL.
- **Quality:** validation, quarantine and reconciliation reports.
- **Orchestration:** Apache Airflow DAG.
- **Infrastructure:** Terraform.
- **CI:** GitHub Actions Python test workflow.

The diagram is a logical overview. It does not imply that every component runs automatically in one deployed production environment.
