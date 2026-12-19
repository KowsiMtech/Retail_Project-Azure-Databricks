# Retail Sales Data Engineering | Azure Databricks

![Project Status](https://img.shields.io/badge/Status-Completed-brightgreen)

An incremental retail analytics pipeline built on Azure Databricks, Apache Spark and Delta Lake. The platform ingests customer, product and sales events from Azure Data Lake Storage Gen2, maintains historical dimensions and publishes curated datasets for retail analytics.

**Release:** v2.0.0 | **Status:** Completed — DEV and PROD deployment, end-to-end execution and post-run reconciliation verified.

## Architecture

```mermaid
%%{init: {"flowchart": {"htmlLabels": false, "padding": 25, "nodeSpacing": 60, "rankSpacing": 50}}}%%
flowchart TD
    A["ADLS Gen2<br/>Customers, Products, Sales"]
    B["Auto Loader<br/>AvailableNow"]
    C["Bronze Layer<br/>Raw Delta Tables"]
    D["Structured Streaming<br/>foreachBatch"]
    E["Data Quality<br/>Cleansing and Validation"]
    F["Event Ledger<br/>Accepted Business Events"]
    Q["Quarantine<br/>Invalid Records"]
    G["Silver Sales"]
    H["SCD2 History"]
    I["CDF: Affected Keys"]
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
    F --> U["SCD1 Current State"]
    G --> I
    H --> I
    I --> J
    J -->|Unresolved| K
    J -->|Resolved| L
    L --> M
    M --> N
    N --> O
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
    class D,F,G,H,I,U silver
    class J,L,M,N,O,P,S,T gold
    class E,R quality
    class Q,K exception
```

Unity Catalog governs tables and storage access. Independent durable streaming checkpoints track progress. Delta audit tables capture execution attempts and data quality outcomes.

## Technology stack

Azure Databricks, ADLS Gen2, PySpark, Spark SQL, Delta Lake, Auto Loader, Structured Streaming, Unity Catalog, Databricks Jobs and Asset Bundles, GitHub Actions, Python wheels, pytest and Ruff.

## Engineering capabilities

| Layer | Implementation |
|---|---|
| Bronze | Explicit JSON schemas, rescued fields, file metadata, append-only Delta, checkpointed ingestion |
| Silver | Data quality, deterministic event deduplication, event ledgers, SCD1 current state, SCD2 history and late-arriving dimension reconstruction |
| Gold | Native Delta CDF, affected-key recomputation, historical sales enrichment, pending sales, incremental customer and product reporting |
| Governance | Unity Catalog, environment-specific configuration and service principal execution |
| Delivery | Versioned contracts, automated tests, immutable release artifact promotion, versioned database migrations and PROD approval |
| Operations | Audit history, standard and full reconciliation modes, optional Parquet publication |

## Data model

| Dataset | Business key | Purpose |
|---|---|---|
| Customers | CustomerID | Customer attributes and history |
| Products | ProductID | Product attributes and historical pricing |
| Sales | SaleID | Transaction quantities and dates |

Sales use dimension versions effective on the transaction date. Missing historical matches are retained as pending sales rather than silently discarded.

| Gold table | Grain / purpose |
|---|---|
| `sales_summary` | One enriched row per SaleID |
| `customer_revenue` | CustomerID and CustomerName; revenue |
| `top_products` | ProductID and ProductName; units sold and revenue |
| `top_customers` | Global top three customer reporting groups by revenue, with deterministic tie-breaking |

## Incremental design

Bronze and Silver use independent AvailableNow streams. Gold consumes CDF from Silver sales and customer/product history, identifies impacted sales, and synchronizes affected records against current curated state. A second CDF stage consumes changes from Gold sales summary to recompute impacted customer and product groups. Global top-three ranking is refreshed from the customer revenue table. Deletion reconciliation and validation may scan wider state; this is not a claim that every operation reads only changed rows.

Native checkpoints replace custom Gold version tracking. Replay safety depends on deterministic, idempotent synchronization and preserved checkpoints. Multiple Delta tables are not updated in a single atomic transaction. CDF retention and checkpoint continuity are operational dependencies.

Delta is the primary reporting format. Parquet snapshots are opt-in via `--publish-parquet`; they are not refreshed by the default job.

## Repository layout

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

## CI/CD

CI checks Python lint, contracts, tests, wheel packaging, installed entry points and packaged SQL resources. Deployment retrieves the validated wheel, validates the DEV bundle, applies required database migrations and executes the DEV pipeline. PROD promotion checks release freshness and artifact consistency, validates and deploys the PROD bundle and applies migrations after approval. The PROD pipeline is run separately under controlled execution.

## Verified release results

| Check | DEV | PROD |
|---|---|---|
| Deployment and database migrations | Passed | Passed |
| Four-stage pipeline | Passed | Passed |
| Post-run reconciliation | 15/15 passed | 15/15 passed |
| Reconciliation violations | 0 | 0 |

On 18 December 2026, the first PROD pipeline execution after the CDF release completed successfully. Sales summary history retained earlier versions and recorded three MERGE operations after CDF enablement. A subsequent database deployment skipped all five previously applied migrations. Optional Parquet publication was skipped as configured.

Subsequent checkpoint reuse and changed-record-only processing remain to be verified on a planned later run. No performance or cost improvement is claimed. This is an independent portfolio project using production-oriented practices, not a commercial production workload.

## Local verification

From the repository root in a supported Python environment:

```bash
python -m pip install -r requirements-dev.txt
python -m pip install -e '.[contracts]'
ruff check .
python -m pytest -q
python -m build
```

Use the CI workflow as the authoritative reference for the full artifact validation sequence and required runtime dependencies. Configure environment-specific bundle variables and authorized identities before deploying; never commit credentials.

## Documentation

- [Architecture and design](docs/ARCHITECTURE.md)
- [Validation and release acceptance](docs/VALIDATION.md)
- [Operations and recovery](docs/OPERATIONS.md)
