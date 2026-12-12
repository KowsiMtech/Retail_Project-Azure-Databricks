# Retail Sales Data Engineering | Azure Databricks

An incremental retail analytics pipeline built on Azure Databricks, Apache Spark and Delta Lake. The platform ingests customer, product and sales events from Azure Data Lake Storage Gen2, maintains historical dimensions and publishes curated datasets for retail analytics.

The solution combines checkpoint-based ingestion, data quality controls, historical reporting, operational auditing and automated deployment within a Unity Catalog-governed environment.

## Architecture

```mermaid
flowchart TD
    A[ADLS Gen2 - JSON landing files] --> B[Auto Loader - AvailableNow]
    B --> C[Bronze - Delta tables]
    C --> D[Structured Streaming - foreachBatch]
    D --> E[Data quality and event deduplication]
    E --> F[Silver - Current records and SCD2 history]
    E --> Q[Quarantine]
    F --> G[Gold - Retail analytics]
    G --> H[Delta and Parquet outputs]
    H --> I[Reconciliation and validation]
    G --> Q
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

```text
.
├── .github/workflows/       # CI and deployment workflows
├── docs/                    # Validation documentation and evidence
├── notebooks/
│   ├── 01_ingestion.py
│   ├── 02_transformation.py
│   ├── 03_aggregation.py
│   └── 04_validation.py
├── pipeline/job.yml         # Job orchestration
├── sql/                     # Catalog DDL and monitoring queries
├── src/
│   ├── autoloader.py        # Streaming ingestion and transformation
│   ├── incremental.py       # Event processing and reporting
│   ├── scd.py               # Current and historical dimensions
│   ├── quality.py           # Validation and reconciliation
│   ├── audit.py             # Operational auditing
│   └── config.py            # Environment configuration
├── tests/                   # Automated and runtime tests
├── databricks.yml           # Bundle targets and variables
├── pyproject.toml           # Project tooling configuration
└── requirements-dev.txt     # Local development dependencies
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
