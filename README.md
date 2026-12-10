# Retail Sales — incremental batch pipeline

A standalone Azure Databricks retail data pipeline with isolated catalog and storage paths.

## Setup
1. Reuse existing Unity Catalog external locations (raw, processed, uc-managed). Grant the job identity appropriate file, catalog, schema and table permissions. Execute `sql/ddl/01_catalog.sql`, `sql/ddl/02_schemas.sql`, `sql/ddl/03_audit.sql`, `sql/ddl/04_control.sql` in order. For PROD adapt catalog, account and managed path to the actual environment.
2. Use a compatible Databricks runtime with Delta and Python 3.11. Configure CLI authentication and `BUNDLE_VAR_cluster_id`. DEV defaults to the existing account; PROD requires `BUNDLE_VAR_account`. UC handles storage access; no Spark OAuth settings are set.
3. Demo: set `BUNDLE_VAR_demo_mode=true` and `BUNDLE_VAR_batch_id=1`, then `databricks bundle validate -t dev`, `databricks bundle deploy -t dev`, `databricks bundle run -t dev retail_sales_pipeline`. Repeat with batch 2 then 3 (redeploy each time). Batch 3 contains an earlier business timestamp than batch 2. Replay batch 3 to test idempotency. Do not run concurrent jobs or manually edit the feed.
4. Real feed: publish immutable Delta datasets under `raw/<catalog>/incremental/<batch_id>/<dataset>` for all three datasets, with original business columns plus UTC `UpdatedAt` timestamp and `BatchID` long. Publish only closed, contiguous batches; empty datasets must have schemas. Set demo mode false. No deletes are modeled. Business timestamps must be reliable; same-key same-time conflicts are quarantined, not arbitrarily ranked.

## Design and limitations
- Batch ID is an arrival watermark, independent of business event time. Only the next batch or last committed batch may run. Watermark advances after validation. Single writer required. The event ledger uses deterministic hashes and insert-only Delta MERGE; current and history tables synchronize affected business keys using Delta MERGE; reports are fully refreshed to reflect historical corrections.
- Exact duplicates collapse. Invalid typed records are quarantined per batch; same-key/time conflicts are excluded across all batches. Conflicts require upstream correction or governed ledger remediation; no automatic conflict override. Pending facts with missing as-of dimensions are reconsidered every run. Historical sales are joined to dimensions as of SaleDate midnight UTC (source date granularity).
- SCD1 selects latest valid business event. SCD2 sorts all accepted changes, collapses consecutive unchanged attributes, and uses half-open timestamp intervals. Late dimension changes rebuild history and reports. Facts use latest event per SaleID. Reports exclude unresolved facts, explicitly reconciled against pending sales.
- Retry-safe final state under immutable inputs, not a multi-table atomic transaction. Consumers may see partial updates until validation succeeds. Audit is append-only and can contain repeated events. Error redaction is best effort; restrict audit access.
- GitHub Actions CI runs tests; main-branch CD reruns tests, validates and deploys DEV; manual CD can deploy and run a selected batch. Configure environment secrets DATABRICKS_HOST, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET and variables CLUSTER_ID, STORAGE_ACCOUNT. Configure PROD approval in GitHub environment settings. Demo mode is off in CD; publish source batch first. Terraform not included.

## Testing
`pip install -r requirements-dev.txt` then `python -m pytest -q` with Java 17. Local tests cover existing quality/config checks, late history, conflict handling and error extraction. Live Delta/UC integration and GitHub deployment must be verified in your environment. No claim of production certification.

## Importing this package
Extract the ZIP locally. The repository root contains `databricks.yml`, `src/`, and `notebooks/`. Push the extracted files (including `.github`) to the existing project GitHub repository, then clone its URL using a Databricks Git folder. Do not upload this repository ZIP using the Workspace notebook archive importer. Run the scripts in `sql/ddl/` for initial setup.
