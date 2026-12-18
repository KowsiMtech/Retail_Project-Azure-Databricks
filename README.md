# Retail Sales Data Engineering | Azure Databricks

![Project Status](https://img.shields.io/badge/Status-Completed-brightgreen)

An incremental retail analytics pipeline built on Azure Databricks, Apache Spark and Delta Lake. The platform ingests customer, product and sales events from Azure Data Lake Storage Gen2, maintains historical dimensions and publishes curated datasets for retail analytics.

The solution combines checkpoint-based ingestion, data quality controls, historical reporting, operational auditing and automated deployment within a Unity Catalog-governed environment.

## Architecture

```mermaid
flowchart TD
    A["ADLS Gen2<br/>Customers, Products, Sales"]
    B["Auto Loader<br/>AvailableNow"]
    C["Bronze Layer<br/>Raw Delta Tables"]
    D["Structured Streaming<br/>foreachBatch"]
    E["Data Quality<br/>Cleansing and Validation"]
    F["Event Ledger<br/>Accepted Business Events"]
    Q["Quarantine<br/>Invalid Records"]
    G["Silver Layer<br/>Current Records - SCD Type 1"]
    H["Silver Layer<br/>Historical Records - SCD Type 2"]
    I["Delta Change Data Feed<br/>Affected-Key Identification"]
    J["Gold Processing<br/>Temporal Joins"]
    K["Pending Sales<br/>Unresolved Transactions"]
    L["Sales Summary<br/>Delta Table"]
    M["Change Data Feed<br/>Incremental Aggregation"]
    N["Customer Revenue"]
    O["Top Customers"]
    P["Top Products"]
    R["Reconciliation<br/>Business Validation"]
    S["Reporting-Ready<br/>Delta Tables"]
    T["Optional Parquet<br/>Publication"]

    A --> B --> C --> D --> E
    E -->|Valid| F
    E -->|Invalid| Q
    F --> G
    F --> H
    G --> I
    H --> I
    I --> J
    J -->|Unresolved| K
    J -->|Resolved| L
    L --> M
    M --> N
    M --> O
    M --> P
    L --> R
    K --> R
    N --> R
    O --> R
    P --> R
    R --> S
    S -.-> T

    classDef source fill:#E8F1FC,stroke:#2563EB,color:#172554
    classDef bronze fill:#F5E6D3,stroke:#A16207,color:#713F12
    classDef silver fill:#F1F5F9,stroke:#64748B,color:#1E293B
    classDef gold fill:#FEF3C7,stroke:#D97706,color:#78350F
    classDef quality fill:#DCFCE7,stroke:#15803D,color:#14532D
    classDef exception fill:#FEE2E2,stroke:#DC2626,color:#7F1D1D

    class A,B source
    class C bronze
    class D,F,G,H,I silver
    class J,L,M,N,O,P,S,T gold
    class E,R quality
    class Q,K exception
```

Unity Catalog provides governance across the data layers. Durable checkpoints track ingestion and transformation progress, while centralized audit records capture pipeline execution status.

## Technology Stack

| Component | Technology |
| --- | --- |
| Cloud platform | Microsoft Azure |
| Storage | Azure Data Lake Storage Gen2 |
| Processing | Azure Databricks, PySpark, Spark SQL |
| Incremental ingestion | Databricks Auto Loader |
| Incremental transformation | Spark Structured Streaming |
| Table format | Delta Lake |
| Governance | Unity Catalog |
| Orchestration | Databricks Jobs |
| Deployment | Databricks Asset Bundles |
| CI/CD | GitHub Actions |
| Authentication | OAuth machine-to-machine, service principal |
| Testing | pytest, Ruff, Delta Lake integration tests |

## Data Model

| Dataset | Business key | Purpose |
| --- | --- | --- |
| Customers | CustomerID | Customer attributes and historical changes |
| Products | ProductID | Product attributes and historical pricing |
| Sales | SaleID | Retail transactions, quantities and sale dates |

Business event timestamps determine dimension effective periods. Sales are enriched using the customer and product versions effective on the transaction date.

## Pipeline Design

### Bronze — Incremental Ingestion

- Discover new immutable JSON files using Auto Loader.
- Apply explicit source schemas and rescue unexpected fields.
- Capture source file metadata and ingestion timestamps.
- Persist incoming records in append-only Delta tables.
- Maintain independent, durable checkpoints for each dataset.

### Silver — Transformation and Historical Modeling

- Validate business keys, required attributes, email addresses, prices and quantities.
- Deduplicate business events using deterministic event identifiers.
- Persist accepted events in Delta event ledgers.
- Quarantine invalid payloads, rescued records and conflicting events.
- Maintain SCD Type 1 current-state tables and SCD Type 2 customer and product history.
- Reconstruct affected dimension histories for late-arriving events.

### Gold — Retail Analytics

| Dataset | Description |
| --- | --- |
| `sales_summary` | Transaction-level sales enriched with historically accurate customer and product attributes |
| `top_customers` | Top three customers ranked by revenue |
| `top_products` | Product-level quantity and revenue aggregation |

Gold datasets are recomputed from curated Silver state and published in Delta and Parquet formats. Sales without matching historical dimensions are tracked separately as pending sales.

### Validation

The validation stage reconciles sales coverage, checks fact uniqueness, verifies dimension effective intervals and current-state consistency, and compares published outputs with expected results.

## Incremental Processing and Recovery

The pipeline uses the `AvailableNow` trigger to process available data and terminate after completion. Bronze ingestion and Silver transformation maintain separate checkpoints for each dataset.

Event-level deduplication and deterministic dimension reconstruction support safe retries. Checkpoints are preserved between executions. Aggregation can be rerun from durable Silver state without re-ingesting source files.

Checkpoint progress is maintained independently by each streaming query. Writes across multiple tables are not a single atomic transaction; execution is serialized and recovery relies on idempotent processing rather than an end-to-end exactly-once transaction guarantee.

## Data Quality and Observability

Invalid and rescued records are retained in quarantine for investigation. Corrected records can be submitted as new source events. Conflicting payloads for the same business key and event timestamp require explicit business resolution.

Centralized Delta audit records capture:

- Job run identifier and pipeline stage.
- Dataset and execution status.
- Event timestamp and available row counts.
- Error classification and sanitized error details.
- Silver micro-batch identifier and checkpoint-based query identifier.

Stage and micro-batch audit records track execution attempts and support failure investigation. Bronze ingestion uses stage-level auditing and native streaming checkpoints.

## Repository Structure

## Repository Structure

```text
.
├── .github/workflows/       # CI/CD and environment deployments
├── contracts/               # Versioned data contracts
├── docs/                    # Architecture, operations and validation
├── notebooks/               # Pipeline notebooks and test data generation
├── pipeline/                # Job and database deployment orchestration
├── sql/
│   ├── ddl/                 # Database initialization
│   ├── migrations/          # Versioned database migrations
│   └── queries/             # Operational monitoring
├── src/
│   ├── entrypoints/         # Application task entry points
│   ├── audit.py             # Operational auditing
│   ├── autoloader.py        # Incremental ingestion and transformation
│   ├── config.py            # Environment configuration
│   ├── control.py           # Pipeline control
│   ├── data_contracts.py    # Data contract validation
│   ├── data_quality.py      # Metadata-driven data quality
│   ├── generator.py         # Synthetic retail data generation
│   ├── gold.py              # Gold reporting and aggregation
│   ├── incremental.py       # Incremental event and CDF processing
│   ├── migrations.py        # Database migration framework
│   ├── quality.py           # Validation and reconciliation
│   └── scd.py               # Current and historical dimensions
├── tests/                   # Automated and manual validation
├── databricks.yml           # Databricks Asset Bundle configuration
├── pyproject.toml           # Project configuration
├── setup.py                 # Python packaging
├── requirements-dev.txt    # Development dependencies
└── README.md
```

## CI/CD and Deployment

Continuous integration runs linting, unit tests and Delta Lake integration tests on pushes and pull requests. The deployment workflow validates and deploys the Databricks bundle, with optional pipeline execution.

The four pipeline tasks execute sequentially: ingestion, transformation, aggregation and validation. The job is configured for a single concurrent run.

### Environment Configuration

| Setting | DEV | PROD |
| --- | --- | --- |
| Unity Catalog | `retail_sales_v2_dev` | `retail_sales_v2_prod` |
| Storage and compute | Environment-specific | Environment-specific |
| Credentials | GitHub environment secrets | GitHub environment secrets |

Production is a defined deployment target and requires provisioned infrastructure, environment-specific configuration and acceptance validation before use.

### Prerequisites

- Unity Catalog-enabled Azure Databricks workspace and compatible classic compute.
- ADLS Gen2 storage, external locations and required catalog and schema objects.
- Deployment identity with appropriate workspace, compute, catalog and storage permissions.
- Configured GitHub environment secrets and bundle variables.

### Local Quality Checks

```bash
pip install -r requirements-dev.txt
ruff check .
python -m pytest -q
```

Local integration tests require a compatible Java installation. Auto Loader runtime behavior is validated within Databricks rather than local Spark.

### Bundle Deployment

With authentication and required bundle variables configured:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev retail_sales_pipeline
```

## Testing and Validation

Validation covers incremental ingestion, duplicate handling, historical dimension accuracy, late-arriving events, data quality quarantine, checkpoint-based retries and reporting reconciliation.

See [Validation and Acceptance Criteria](docs/VALIDATION.md) for the runtime verification matrix and release acceptance criteria.
