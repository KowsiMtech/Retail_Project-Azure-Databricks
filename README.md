# Retail Sales V2 | Azure Databricks

Scheduled incremental processing using Auto Loader and Delta Structured Streaming with AvailableNow. Existing classic compute, Unity Catalog, ADLS and Asset Bundle are retained. No continuous streaming or serverless compute is required by this design.

## Migration (DEV only)

1. Stop all old jobs and prevent concurrent manual runs. Preserve the existing catalog, tables, audit and raw Delta sources. Back up existing reporting tables and record their counts and history before running the new code.
2. Review the actual deployed source against this package (integrated with the supplied latest V2 repository archive, not a live Git checkout). Copy files into the existing repository, preserving `.git`. Do not deploy PROD.
3. Confirm external location READ FILES and WRITE FILES, catalog/schema access and CREATE TABLE/MODIFY/SELECT for the executing identity. Existing cluster must support Auto Loader and Unity Catalog. Use directory listing, not managed file events.
4. Run `00_migrate_sources` once on classic compute with the explicit list of all approved existing source batches. It exports JSON into new immutable landing paths and verifies existing exports on retry. Do not export unapproved failed batches. Existing ledgers remain intact; replay deduplicates by EventID. Verify existing ledger schema and EventID calculation match this package before proceeding. If they differ, stop and reconcile before migration.
5. Before deploying, inspect the audit schema and apply `sql/migrations/01_micro_batch_audit.sql` once if both columns are absent (add only the missing column if partially migrated). Fresh installations use the updated audit DDL. Deploy DEV only, using the existing deployment identity and cluster. Disable the previous job if it is a separate deployment. Run the four tasks sequentially. Compare reporting counts, SCD history and quarantine against the pre-migration baseline; investigate differences before accepting cutover.
6. Run again with no new files; Bronze counts and business outputs should remain unchanged. Publish a new immutable demo event using `99_publish_demo`, then run again. Verify new Bronze rows, current state, history, and audit. Never delete checkpoints to force replay.

## Design

Auto Loader reads JSON from `landing/{dataset}` and appends to `raw.{dataset}_bronze`. Separate durable checkpoints under `raw/autoloader` track file ingestion and Delta Bronze consumption. `foreachBatch` validates payloads, quarantines invalid/rescued records and merges events by business hash. Affected keys are reconstructed from the existing event ledger for SCD1 and SCD2. Same-key/time conflicting payloads are quarantined. BatchID is optional legacy provenance, not a processing parameter. The legacy incremental_state is retained for historical reference only. Checkpoints advance independently after their respective writes; final validation does not roll them back. Failed aggregation/validation can be retried from durable transformed state. Multi-table writes are not atomic; single-writer execution and idempotent replay are required. Corrected invalid records must arrive in new immutable files; existing quarantine is retained as history. Conflict correction requires an explicit business resolution policy.

Aggregation remains full recomputation. Native AUTO CDC is not introduced because this design retains the existing classic Jobs and custom business conflict semantics. No claim of end-to-end exactly-once transactions is made.

## Deployment

`databricks bundle validate -t dev --var="cluster_id=1205-232803-31vaiffe"`

`databricks bundle deploy -t dev --var="cluster_id=1205-232803-31vaiffe"`

`databricks bundle run -t dev retail_sales_pipeline --var="cluster_id=1205-232803-31vaiffe"`

GitHub CI runs on push; deployment is manual with optional execution. Keep existing DEV environment secrets and variables. Auto Loader requires Databricks runtime; local pytest cannot exercise cloudFiles. See docs/VALIDATION.md for acceptance checks.

## Micro-batch audit
Silver foreachBatch attempts log STARTED, SUCCEEDED or FAILED with job run ID, dataset, micro_batch_id and query_id (the stable checkpoint path, not Spark runtime UUID). Row count is null for these events to avoid an extra Spark action. Stage-level events retain null micro-batch fields. Audit rows are attempt history, not an exactly-once ledger. Bronze ingestion uses the native Delta sink and checkpoint; it retains stage-level auditing only.
