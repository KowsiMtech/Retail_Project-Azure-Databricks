# Retail Sales Data Engineering | Azure Databricks

An incremental retail analytics platform that ingests customer, product and sales events from Azure Data Lake Storage Gen2, maintains historical dimensions, and publishes transaction-level and aggregated reporting datasets using Delta Lake.

**Release:** v2.0.0 | **Status:** DEV runtime validated; PROD deployment and database migrations succeeded. PROD runtime acceptance remains pending.

## Architecture

```mermaid
flowchart TD
 A[ADLS Gen2 JSON landing] --> B[Auto Loader AvailableNow]
 B --> C[Bronze Delta]
 C --> D[Structured Streaming foreachBatch]
 D --> E[Validation and event deduplication]
 E --> Q[Quarantine]
 E --> S[Silver current state and SCD2 history]
 S -->|Delta CDF| G[Gold sales summary]
 S -->|Unmatched sales| P[Pending sales]
 G -->|Delta CDF| R[Customer revenue and product metrics]
 R --> T[Global top 3 customers]
 G --> V[Validation and reconciliation]
 R --> V
 T --> V
 G -. Optional .-> X[Parquet snapshots]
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

```text
.github/workflows/     CI and environment promotion
contracts/             Versioned source contracts and active versions
notebooks/             Interactive and development utilities
pipeline/              Wheel-based job and database deployment definitions
sql/ddl/               Baseline catalog and metadata definitions
sql/migrations/        Ordered database changes
sql/queries/           Operational monitoring
src/entrypoints/       Executable wheel tasks
src/autoloader.py      Bronze and Silver streaming
src/incremental.py     Event processing and historical reporting helpers
src/scd.py             Dimension history and synchronization
src/gold.py            Incremental Gold CDF processing
src/data_contracts.py  Contract compatibility checks
src/migrations.py      Migration execution and verification
src/data_quality.py    Data quality framework
src/quality.py         Reconciliation helpers
src/audit.py           Operational audit
tests/                Automated and manual tests
```

## CI/CD

CI checks Python lint, contracts, tests, wheel packaging, installed entry points and packaged SQL resources. Deployment retrieves the validated wheel, validates the DEV bundle, applies required database migrations and executes the DEV pipeline. PROD promotion checks release freshness and artifact consistency, validates and deploys the PROD bundle and applies migrations after approval. The PROD pipeline is run separately under controlled execution.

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
