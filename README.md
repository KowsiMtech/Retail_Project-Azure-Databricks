# Retail Sales Data Engineering | Azure Databricks

![Project Status](https://img.shields.io/badge/Status-Completed-brightgreen)
![Release](https://img.shields.io/badge/Release-v2.0.0-blue)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Databricks](https://img.shields.io/badge/Azure-Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta-Lake-00ADD8)
![GitHub Actions](https://img.shields.io/badge/CI%2FCD-GitHub_Actions-2088FF?logo=githubactions&logoColor=white)

## Project Overview

An end-to-end retail data engineering platform built on Azure Databricks to process incremental customer, product and sales data and deliver reliable, analytics-ready datasets.

The platform implements a Medallion Architecture on Azure Data Lake Storage Gen2 using Databricks Auto Loader, Structured Streaming, PySpark and Delta Lake. Independent native checkpoints track processing progress across ingestion, transformation and reporting.

Business processing includes event deduplication, SCD Type 1 and Type 2, late-arriving dimension handling, temporal sales enrichment, pending sales reconciliation and incremental Gold reporting using Delta Change Data Feed.

Metadata-driven data quality, quarantine management, versioned data contracts, operational auditing and database migrations support data reliability and governance. A modular Python application, automated tests, wheel packaging, Databricks Asset Bundles and GitHub Actions support controlled DEV and PROD deployments.

This independent portfolio project has been deployed and executed in both environments, with all 15 post-run reconciliation checks passing in each environment.

## Project Objectives

- Build a reusable and modular data processing framework.
- Process newly arriving data without repeatedly ingesting historical files.
- Maintain accurate customer and product history using Slowly Changing Dimensions.
- Handle duplicate events, late-arriving records and missing dimension references.
- Incrementally maintain analytical datasets using Delta Change Data Feed.
- Establish consistent data quality and schema governance.
- Automate testing, packaging and environment-specific deployments.
- Support reliable pipeline retries and operational monitoring.

## Architecture

The platform follows a layered Medallion Architecture, with independent processing stages and durable checkpoints.

```mermaid
flowchart TD
    A["ADLS Gen2"] --> B["Auto Loader"]
    B --> C["Bronze Delta"]
    C --> D["Silver Processing"]
    D --> E["Data Quality"]
    E -->|Invalid| Q["Quarantine"]
    E -->|Valid| F["Event Ledger"]
    F --> G["SCD Type 1"]
    F --> H["SCD Type 2"]
    E -->|Valid sales| V["Silver Sales"]
    V --> I["Delta CDF"]
    H --> I
    I --> J["Temporal Joins"]
    J --> K["Pending Sales"]
    J --> L["Sales Summary"]
    L --> M["Delta CDF"]
    M --> N["Customer Revenue"]
    N --> O["Top Customers"]
    M --> P["Top Products"]
    K --> R["Validation"]
    L --> R
    N --> R
    O --> R
    P --> R
    L -.-> T["Optional Parquet"]
    N -.-> T
    O -.-> T
    P -.-> T

    classDef source fill:#E8F1FC,stroke:#2563EB,color:#172554
    classDef bronze fill:#F5E6D3,stroke:#A16207,color:#713F12
    classDef silver fill:#F1F5F9,stroke:#64748B,color:#1E293B
    classDef gold fill:#FEF3C7,stroke:#D97706,color:#78350F
    classDef quality fill:#DCFCE7,stroke:#15803D,color:#14532D
    classDef exception fill:#FEE2E2,stroke:#DC2626,color:#7F1D1D

    class A,B source
    class C bronze
    class D,F,G,H,I,V silver
    class J,L,M,N,O,P,T gold
    class E,R quality
    class Q,K exception
```

### Architecture Components

| Component | Responsibility |
|---|---|
| ADLS Gen2 | Source files, Delta datasets and streaming checkpoints |
| Bronze | Incremental ingestion and raw data preservation |
| Silver | Data cleansing, deduplication and historical dimension management |
| Gold | Historical sales enrichment and analytical aggregations |
| Quarantine | Invalid and conflicting business records |
| Metadata | Pipeline auditing, quality rules and migration history |
| Unity Catalog | Data governance and access management |
| Databricks Jobs | Pipeline orchestration and task execution |
| GitHub Actions | Continuous integration and deployment |

## Technology Stack

| Category | Technologies |
|---|---|
| Cloud Platform | Microsoft Azure |
| Data Storage | Azure Data Lake Storage Gen2 |
| Data Processing | Azure Databricks, Apache Spark, PySpark |
| Programming | Python, SQL |
| Storage Format | Delta Lake, JSON, Parquet |
| Incremental Processing | Auto Loader, Structured Streaming, Delta CDF |
| Data Governance | Unity Catalog |
| Infrastructure Provisioning | Terraform (maintained separately from tracked application code) |
| Orchestration | Databricks Jobs |
| Deployment | Databricks Asset Bundles |
| CI/CD | GitHub Actions |
| Testing | pytest |
| Code Quality | Ruff |
| Packaging | Python Wheel |
| Version Control | Git, GitHub |

## Azure Infrastructure

The platform uses Azure storage and Databricks resources with environment-specific configurations.

Key infrastructure components include:

- Azure Data Lake Storage Gen2.
- Azure Databricks workspaces.
- Unity Catalog catalogs and schemas.
- Storage credentials and external locations.
- Service principals for automated deployment and execution.
- Databricks job compute.
- Environment-specific storage paths and checkpoints.

DEV and PROD configurations are maintained separately to prevent normal pipeline execution from mixing environment data or processing state.

Infrastructure provisioning and application deployment are treated as separate responsibilities. Terraform provisioning is maintained separately from the tracked application code.

## Data Model

The source data represents three core retail business entities.

| Dataset | Business Key | Description |
|---|---|---|
| Customers | CustomerID | Customer information and attribute changes |
| Products | ProductID | Product information and historical pricing |
| Sales | SaleID | Retail transactions, quantities and transaction dates |

Synthetic retail data is generated to simulate initial loads, incremental arrivals and business record changes.

The processing model supports current-state records, historical dimensions and transaction-level reporting.

## Data Pipeline Implementation

### Bronze Layer — Incremental Ingestion

The Bronze layer ingests incoming JSON files using Databricks Auto Loader.

Each dataset maintains independent schema and checkpoint locations, allowing ingestion progress to be tracked across executions.

Implementation includes:

- Incremental file discovery.
- Explicit source schemas.
- Schema rescue handling.
- Source file metadata and ingestion timestamps.
- Append-only Delta storage.
- Independent streaming checkpoints.
- AvailableNow trigger for scheduled incremental processing.

The AvailableNow trigger processes available input and terminates when processing is complete, avoiding the need for continuously running streaming compute.

### Silver Layer — Data Transformation

The Silver layer converts raw records into validated and structured business datasets.

Transformations are executed using Structured Streaming and `foreachBatch`, with Delta Lake operations used to maintain curated tables.

Processing includes:

- Data type validation and standardization.
- Business key validation.
- Duplicate event detection.
- Conflicting event handling.
- Metadata-driven data quality checks.
- Accepted event ledger maintenance.
- SCD Type 1 and Type 2 processing.
- Late-arriving dimension event handling.
- Quarantine management.

#### SCD Type 1

SCD Type 1 maintains the latest business state for customer and product records.

Delta MERGE operations synchronize incoming changes with existing records using business keys.

#### SCD Type 2

SCD Type 2 maintains historical customer and product versions with effective date intervals.

Rather than assuming dimension changes always arrive in chronological order, the implementation maintains accepted business events and reconstructs the history of affected business keys when required.

The processing approach includes:

1. Identify affected business keys.
2. Retrieve accepted historical events.
3. Detect meaningful attribute changes using deterministic hashing.
4. Reconstruct effective date intervals using Spark window functions.
5. Generate deterministic historical surrogate keys.
6. Synchronize the resulting history using Delta MERGE.

This approach supports late-arriving events while preserving historical consistency.

### Gold Layer — Analytical Processing

The Gold layer produces transaction-level and aggregated retail reporting datasets.

Sales records are enriched using the customer and product dimension versions effective on the transaction date.

Temporal joins ensure that historical sales are associated with the appropriate historical dimension attributes and product pricing.

Sales without matching historical dimensions are maintained as pending records instead of being silently discarded.

#### Gold Reporting Tables

| Table | Description |
|---|---|
| `sales_summary` | Enriched transaction-level sales reporting |
| `customer_revenue` | Revenue aggregated by customer reporting group |
| `top_customers` | Top three customer reporting groups by revenue |
| `top_products` | Product-level units sold and revenue |

Delta Lake is the primary reporting format. Optional Parquet publication is available for downstream consumers requiring file-based access.

## Incremental Processing Architecture

Incremental processing spans Bronze, Silver and Gold. Auto Loader discovers incoming source files, Structured Streaming processes Bronze records in checkpoint-driven micro-batches, and Delta Change Data Feed identifies downstream changes for Gold reporting.

Gold processing identifies affected sales and reporting groups and recalculates them from authoritative Delta tables rather than routinely rebuilding all historical reporting outputs. Some reconciliation and global ranking operations can still read wider datasets.

Independent checkpoints and replay-safe business-state synchronization support reliable retries. Subsequent checkpoint reuse and measured performance improvements remain to be verified.

### Change Propagation

```mermaid
flowchart TD
    A["Silver Sales"] --> D["Delta CDF"]
    B["Customer History"] --> D
    C["Product History"] --> D
    D --> E["Affected Sales"]
    E --> F["Historical Enrichment"]
    F --> G["Sales Summary"]
    F --> H["Pending Sales"]
    G --> I["Delta CDF"]
    I --> J["Affected Groups"]
    J --> K["Customer Revenue"]
    J --> L["Top Products"]
    K --> M["Top Customers"]
```

The incremental Gold implementation operates in two stages.

#### Stage 1 — Incremental Sales Enrichment

Changes from Silver sales and historical dimension tables identify affected sales records.

Sales changes identify affected transactions directly, while dimension changes identify related customer or product keys and their associated transactions.

Affected sales are recalculated from authoritative Silver data and synchronized with Gold and pending sales tables.

#### Stage 2 — Incremental Reporting Aggregation

Changes from the Gold sales summary identify affected customer and product reporting groups.

The relevant groups are recalculated from current Gold data and synchronized with the reporting tables.

Obsolete reporting groups are reconciled, and the global top-three customer ranking is refreshed.

Recalculating affected groups rather than directly adding CDF amounts simplifies the handling of updates, deletes and replayed processing.

### Checkpoint Management

Native Structured Streaming checkpoints maintain processing progress independently across Bronze, Silver and Gold streams.

Gold uses Spark-managed streaming progress rather than application-managed CDF offsets.

Checkpoint locations are preserved across normal executions and retries. Subsequent Gold checkpoint reuse and changed-record-only processing have not yet been independently verified.

## Data Quality Framework

Data quality is integrated into the transformation and validation stages rather than being treated as a separate reporting activity.

The platform implements metadata-driven quality rules covering business key integrity, required fields, duplicate records and other dataset-specific validation requirements.

### Quality Processing

```mermaid
flowchart LR
    A["Incoming Records"] --> B["Quality Rules"]
    B -->|Passed| C["Curated Data"]
    B -->|Failed| D["Quarantine"]
    B --> E["Quality Results"]
    E --> F["Audit Tables"]
```

The framework maintains quality rule definitions, rule execution results and batch-level outcomes.

Invalid records remain available for investigation without contaminating curated reporting datasets.

## Data Contracts

Versioned YAML data contracts define the expected structure of customer, product and sales datasets.

```text
contracts/
├── active.yaml
├── customers/
│   └── v1.0.0.yaml
├── products/
│   └── v1.0.0.yaml
└── sales/
    └── v1.0.0.yaml
```

Each contract defines dataset fields, data types, required attributes, business keys and source format expectations.

Contract validation is integrated into CI to enforce:

- Valid contract definitions.
- Semantic versioning.
- Published contract immutability.
- Schema compatibility.
- Required field validation.
- Runtime schema alignment.

This establishes a controlled approach to source schema changes alongside runtime data quality validation.

## Database Migration Framework

Database changes are managed through ordered SQL migrations instead of manually modifying environment tables.

| Migration | Purpose |
|---|---|
| 001 | Micro-batch audit framework |
| 002 | Gold external table registration |
| 003 | Data quality metadata tables |
| 004 | Data quality rule initialization |
| 005 | Incremental Gold processing support |

The migration framework records execution attempts, checksums and verification results.

Previously successful migrations are skipped during subsequent deployment executions, while failed migrations remain traceable for investigation and retry.

## Pipeline Orchestration

The platform is orchestrated using Databricks Jobs with four sequential processing stages.

```mermaid
flowchart LR
    A["Ingestion"] --> B["Transformation"]
    B --> C["Aggregation"]
    C --> D["Validation"]
```

| Task | Responsibility |
|---|---|
| Ingestion | Discover and ingest source files |
| Transformation | Validate and maintain Silver datasets |
| Aggregation | Incrementally synchronize Gold reporting tables |
| Validation | Verify data integrity and reporting consistency |

Each stage is implemented as a Python wheel entry point.

Business logic is maintained in reusable Python modules rather than being embedded entirely within notebooks.

## CI/CD

GitHub Actions and Databricks Asset Bundles automate application validation, packaging and environment deployments.

```mermaid
flowchart TD
    A["Feature Branch"] --> B["Pull Request"]
    B --> C["CI Checks"]
    C --> D["Merge to Main"]
    D --> E["Validated Wheel"]
    E --> F["DEV Deployment"]
    F --> X["Required DEV Migrations"]
    X --> G["DEV Pipeline"]
    G --> H["DEV Validation"]
    H --> I["Manual Approval"]
    I --> J["PROD Deployment"]
    J --> K["Required PROD Migrations"]
    K --> Y["Release Complete"]
    Y -.-> L["Controlled PROD Run"]
    L --> M["PROD Validation"]
```

### Continuous Integration

The CI workflow validates:

- Python code quality.
- Automated unit and integration tests.
- Data contract compatibility.
- Python wheel packaging.
- Installed application entry points.
- Packaged SQL resources.

### Continuous Deployment

The deployment workflow promotes the validated application artifact through environment-specific stages.

DEV deployment includes database initialization, required migrations and pipeline execution.

PROD promotion requires approval and deploys the validated artifact using environment-specific configurations. Required database migrations run automatically when migration change detection or an explicit migration request requires them. Successful migration completion is required before dependent processing.

PROD pipeline execution is controlled separately from application deployment. Manual execution is intentional for this portfolio to control compute costs and release timing. Recurring business workloads can instead use scheduled or event-driven execution. Documentation-only changes do not require a new data processing run; deployment path filtering is a future improvement.

## Testing and Validation

The testing strategy combines automated code-level testing with runtime validation in Databricks.

| Testing Area | Coverage |
|---|---|
| Configuration | Environment-specific application settings |
| Data Quality | Rule evaluation and invalid record handling |
| Data Contracts | Versioning and schema compatibility |
| Incremental Processing | Event processing and affected-key logic |
| Gold Processing | Sales enrichment and reporting synchronization |
| Database Migrations | Execution tracking and retry behavior |
| Auditing | Pipeline and micro-batch execution records |
| Data Generation | Synthetic source data generation |
| Integration | Interaction between processing components |

The platform provides standard and full validation modes.

Standard validation verifies key integrity, sales coverage, dimension history and reporting consistency.

Full validation provides additional historical recomputation and reconciliation when stronger verification is required.

## Implementation Challenges

### Historical Dimension Changes

Dimension events may arrive after their effective business dates.

Maintaining only the latest dimension state would produce incorrect historical sales reporting.

The implementation addresses this through accepted event ledgers, affected-key history reconstruction and temporal joins.

### Incremental Gold Maintenance

Full reporting recomputation becomes increasingly expensive as historical data grows.

Delta Change Data Feed was introduced to identify affected sales and reporting groups, with native checkpoints maintaining processing progress.

### Missing Dimension References

Sales records may arrive before the required customer or product dimension records.

Pending sales processing preserves unresolved transactions and allows them to be reconsidered when relevant dimension data becomes available.

### Database Migration Permissions

During DEV deployment, incremental Gold migration encountered an external location permission failure.

The execution identity and required Unity Catalog privilege were identified, the permission was corrected and the failed deployment was retried.

Both the failed and successful migration attempts were retained in the migration history.

A subsequent PROD migration execution confirmed that previously successful migrations were skipped.

### Processing Reliability

Streaming retries can re-execute a micro-batch after a partial failure.

Deterministic business keys, event deduplication, Delta MERGE operations and durable checkpoints are used to support replay-safe synchronization.

Individual Delta table operations are transactional, while multi-table consistency is maintained through retryable processing and reconciliation.

## Project Results

The platform was successfully deployed, executed and validated in both DEV and PROD environments.

### Environment Validation

| Verification | DEV | PROD |
|---|---|---|
| Application Deployment | Passed | Passed |
| Database Migrations | Passed | Passed |
| Ingestion | Passed | Passed |
| Transformation | Passed | Passed |
| Aggregation | Passed | Passed |
| Standard Validation | Passed | Passed |
| Post-Run Reconciliation | 15/15 | 15/15 |
| Reconciliation Violations | 0 | 0 |

### PROD Pipeline Validation

![PROD Pipeline Validation](docs/screenshots/157_PROD_Pipeline_Validation_Success.png)

### Data Reconciliation

Post-run reconciliation verifies sales coverage, business key integrity, historical dimension consistency and Gold reporting totals.

All 15 reconciliation checks passed with zero reported violations in both environments.

![PROD Reconciliation](docs/screenshots/159_PROD_Reconciliation_Success.png)

### Incremental Gold Execution

Delta table history confirms successful MERGE operations following the activation of Change Data Feed.

Existing table history was preserved during the transition to incremental Gold processing.

![Incremental Gold MERGE History](docs/screenshots/160_PROD_Incremental_Gold_Merge_History.png)

## Repository Structure

```text
.
├── .github/                         # CI/CD configuration
│   └── workflows/                   # Build and deployment workflows
│       ├── ci.yml                   # Continuous integration
│       └── deploy.yml               # Environment deployments
├── contracts/                       # Versioned source contracts
│   ├── active.yaml                  # Active contract versions
│   ├── customers/                   # Customer contracts
│   ├── products/                    # Product contracts
│   └── sales/                       # Sales contracts
├── docs/                            # Technical documentation
│   ├── ARCHITECTURE.md              # System design
│   ├── VALIDATION.md                # Testing and runtime evidence
│   ├── OPERATIONS.md                # Deployment and recovery
│   └── screenshots/                 # Validation evidence
├── notebooks/                       # Pipeline notebooks and test data generation
├── pipeline/                        # Job orchestration
│   ├── database_deployment.yml      # Database deployment job
│   └── job.yml                      # Data pipeline job
├── sql/                             # Database resources
│   ├── ddl/                         # Baseline database initialization
│   ├── migrations/                  # Versioned database migrations
│   └── queries/                     # Operational monitoring
├── src/                             # Reusable Python application
│   ├── entrypoints/                 # Wheel task entry points
│   ├── audit.py                     # Operational auditing
│   ├── autoloader.py                # Incremental ingestion and transformation
│   ├── config.py                    # Environment configuration
│   ├── control.py                   # Pipeline control
│   ├── data_contracts.py            # Data contract validation
│   ├── data_quality.py              # Metadata-driven data quality
│   ├── generator.py                 # Synthetic retail data generation
│   ├── gold.py                      # Gold reporting and aggregation
│   ├── incremental.py               # Incremental event and CDF processing
│   ├── migrations.py                # Database migration framework
│   ├── quality.py                   # Validation and reconciliation
│   ├── sample.py                    # Sample data utilities
│   └── scd.py                       # Current and historical dimensions
├── tests/                           # Automated and manual validation
├── databricks.yml                   # Databricks Asset Bundle configuration
├── pyproject.toml                   # Project configuration
├── requirements-dev.txt             # Development dependencies
├── setup.py                         # Python packaging
└── README.md                        # Project overview and documentation
```

## Getting Started

### Prerequisites

- Python environment compatible with the project dependencies.
- Azure subscription and configured storage resources.
- Azure Databricks workspace with Unity Catalog.
- Databricks CLI.
- Authorized deployment identity.
- Git.

### Clone the Repository

```bash
git clone https://github.com/KowsiMtech/Retail_Project-Azure-Databricks.git
cd Retail_Project-Azure-Databricks
```

### Install Development Dependencies

```bash
python -m pip install -r requirements-dev.txt
python -m pip install -e '.[contracts]'
```

### Run Code Quality Checks

```bash
ruff check .
```

### Run Automated Tests

```bash
python -m pytest -q
```

### Build the Application Package

```bash
python -m build
```

### Validate the Databricks Bundle

```bash
databricks bundle validate -t dev
```

Environment-specific variables, storage paths and deployment permissions must be configured before deployment.

The GitHub Actions workflows provide the complete automated build and deployment sequence.

## Future Improvements

- Verify checkpoint reuse during subsequent controlled incremental executions.
- Benchmark incremental processing against full recomputation using representative data volumes.
- Evaluate compute sizing and cost optimization under larger workloads.
- Extend operational monitoring with automated alerting.
- Expand recovery testing and operational acceptance scenarios.

## Documentation

Detailed implementation and operational documentation is available below.

| Document | Description |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | System design, processing patterns and engineering decisions |
| [Validation](docs/VALIDATION.md) | Testing strategy, reconciliation and implementation evidence |
| [Operations](docs/OPERATIONS.md) | Deployment, monitoring, troubleshooting and recovery |

## Author

**Kowsalya Gopinathan**

Independent Data Engineering Portfolio Project

Azure Databricks · PySpark · Python · SQL · Delta Lake · Azure Data Engineering