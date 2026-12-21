# Architecture and engineering decisions

[Project overview](../README.md)

The design separates ingestion, business-state maintenance and reporting so each stage can evolve independently.

## Processing boundaries

The job executes ingestion, transformation, aggregation and validation sequentially using Python wheel entry points. The configured job allows one concurrent run and uses single-node job compute (Databricks Runtime 17.3). This is a project-scale configuration, not a measured production capacity recommendation.

Unity Catalog schemas separate raw Bronze, processed Silver, aggregated Gold, quarantine and metadata. Environment-specific catalog and storage configuration prevents normal pipeline paths from mixing DEV and PROD. Storage authorization must also be scoped independently; naming conventions alone are not a security boundary.

## Bronze and Silver

Auto Loader discovers immutable JSON files in dataset-specific landing paths. Explicit schemas and rescue mode preserve unexpected data for investigation. Source path and ingestion timestamp provide traceability. Bronze appends to Delta; Silver reads Bronze through foreachBatch and uses independent checkpoints. Event deduplication, conflict handling and quality rules protect curated data. SCD1 reflects current state; SCD2 retains effective periods and reconstructs affected histories when late events arrive.

## Gold change propagation

1. Enable or verify CDF on Silver sales, customers_history, products_history and Gold sales_summary.
2. Initialize Gold state as required. Each Silver CDF source has its own AvailableNow query and checkpoint.
3. Sales changes identify SaleID directly; dimension changes identify customer/product keys and associated sales. Recompute historical enrichment for impacted sales from durable Silver state.
4. Synchronize Gold and pending sales; reconcile obsolete sales and validate affected records.
5. Read sales_summary CDF using its own checkpoint. Derive affected customer and product IDs, recalculate groups from current Gold state and synchronize results. Remove obsolete groups and refresh global top three.

Recomputing affected groups rather than blindly adding CDF amounts reduces replay and update/delete accounting complexity. It can still read substantial data for high-cardinality or widely affected keys. No benchmark or cost-reduction percentage is claimed.

## Data contracts

`contracts/active.yaml` selects versioned YAML contracts for customers, products and sales. Contracts declare fields, types, requiredness, primary keys, JSON format and rescue policy. `src/data_contracts.py` validates repository structure, semantic versions, compatibility, published-version immutability, runtime schema alignment and required fields. CI checks changes against the base revision. Contracts are a source-schema governance gate, not a replacement for runtime data quality checks or an automatic schema migration engine.

## Database evolution

Baseline DDL initializes the database. Ordered SQL migrations introduce micro-batch auditing (001), Gold external tables (002), DQ metadata (003), DQ rule seeds (004), and incremental Gold support (005). Migration 005 enables sales_summary CDF and creates customer_revenue. The runner tracks attempts, checksums and verification results in schema_migrations; successful migrations are skipped according to runner policy. Partial failures require diagnosis and safe retry, not deletion of audit history.

## Trade-offs

- AvailableNow avoids continuously running compute for periodic workloads, at the expense of trigger latency and startup overhead.
- Delta provides transactional table writes, history and CDF; optional Parquet supports external consumers but adds publication and consistency costs.
- Standard validation is the default; full historical reconciliation is available when stronger assurance is needed.
- Checkpoints are durable progress state, not a backup. CDF history can expire. Multi-table operations are not globally atomic.
- Separate deployment and PROD execution allow a controlled release window; successful deployment is not equivalent to successful processing.

## Runtime evidence

DEV and PROD four-stage executions and post-run reconciliation passed (15/15 checks in each environment). PROD sales_summary history shows CDF configuration followed by MERGE operations at versions 3–5, preserving earlier history. A PROD database deployment rerun skipped migrations 001–005. These observations support the deployed design; subsequent checkpoint reuse and changed-record-only processing remain unverified. See [validation](VALIDATION.md).

## Implementation map

| Module | Responsibility |
|---|---|
| `src/autoloader.py` | File discovery and streaming transformation |
| `src/scd.py` | Current state, historical intervals and temporal enrichment |
| `src/gold.py` | CDF consumption, affected sales and reporting synchronization |
| `src/incremental.py` | Incremental event processing |
| `src/data_contracts.py` | Contract governance |
| `src/migrations.py` | Database evolution |
| `src/audit.py` | Execution audit |

## Gold data flow

```mermaid
flowchart TD
    A[Silver Sales] --> D[CDF]
    B[Customer History] --> D
    C[Product History] --> D
    D --> E[Affected Sales]
    E --> F[Temporal Join]
    F --> G[Sales Summary]
    F --> H[Pending Sales]
    G --> I[Report CDF]
    I --> J[Customer Revenue]
    I --> K[Top Products]
    J --> L[Top Customers]
```
