# Validation and execution evidence

Validation covers schema checks, record reconciliation, dimension history checks, and audit logging across all four pipeline stages.

## Baseline fixture acceptance criteria

| Dataset | Raw rows | Managed rows | Processed rows per format |
|---|---:|---:|---:|
| customers | 20 | 20 | N/A |
| products | 20 | 20 | N/A |
| sales | 40 | 40 | N/A |
| customers_history | N/A | 20 | N/A |
| products_history | N/A | 20 | N/A |
| sales_summary | N/A | N/A | 40 |
| top_customers | N/A | N/A | 3 |
| top_products | N/A | N/A | 20 |

These are initial fixture acceptance criteria; history counts increase as dimension changes are processed. Review VALIDATED and SUCCEEDED audit events for all four stages using the same run ID.

## SCD acceptance criteria

- Type 1 retains the latest attributes for each business key.
- Type 2 retains historical versions with nonoverlapping effective intervals and one current record per key.
- Unchanged dimension records do not create new versions.
- Sales MERGE uses SaleID; historical joins use SaleDate.
- Reconcile the Parquet and Delta exports against the calculated outputs.

## Execution evidence

Store sanitized workspace screenshots in `docs/screenshots/` using the following naming convention:

| File | Evidence |
|---|---|
| 01_job_run.png | Workflow execution graph |
| 02_ingestion.png | Raw dataset schema and counts |
| 03_transformation.png | Managed tables and SCD history |
| 04_aggregation.png | Sales summary and rankings |
| 05_validation.png | Reconciliation results |
| 06_catalog.png | Unity Catalog reporting and metadata tables |
| 07_storage.png | ADLS raw and processed paths |
| 08_audit.png | Run-level audit events |
| 09_tests.png | Unit test output |

Use actual workspace output as execution evidence. Exclude credentials and sensitive configuration values from screenshots. Live execution evidence is pending.
