# Testing and validation

[Project overview](../README.md)

## Automated checks

CI runs lint, contract checks, automated tests, wheel build/install and packaged-resource verification. Runtime tests are needed for cloud permissions, native streaming, checkpoint behavior and actual data reconciliation.

## Validation modes

| Mode | Coverage |
|---|---|
| Standard (default) | Sales coverage and uniqueness, dimension history/current consistency, reporting keys and top-three consistency |
| Full (`--validation-mode full`) | Standard plus historical recomputation and reconciliation of pending sales and all four Gold outputs |
| Parquet (`--validate-parquet`) | Optional comparison of published Parquet snapshots with Delta; only when snapshots have been published |

Gold synchronization also validates affected records during processing. A separate read-only reconciliation notebook can check post-run reporting totals and integrity; it is not a substitute for all full historical acceptance scenarios.

## Observed release evidence — 18 December 2026

| Check | Result |
|---|---|
| CI and DEV deployment | Succeeded |
| DEV four-stage pipeline | Succeeded; 24m 45s |
| DEV standard validation | Succeeded |
| DEV post-run reconciliation | 15 displayed checks passed, zero violations |
| DEV migration 005 | Successful retry recorded alongside original failed attempt |
| DEV Gold checkpoint initialization | Four checkpoint directories observed; sales_summary commit 0 observed |
| PROD bundle and database migration workflow | Succeeded; 11m 19s |
| PROD migration rerun (Bundle #23) | Succeeded; migrations 001–005 skipped; 32 active DQ rules verified |
| PROD four-stage pipeline | All four tasks succeeded; sum of task durations 25m 20s |
| PROD standard validation | Succeeded |
| PROD post-run reconciliation | 15/15 checks passed; zero violations |
| PROD sales summary CDF | Enabled and verified |
| PROD Delta history | Versions 0–2 retained; MERGE operations at versions 3–5 |
| PROD optional Parquet publication | Skipped as configured |
| Subsequent checkpoint reuse and changed-record-only processing | Pending planned subsequent run |
| Performance benchmark | Not measured |

### First PROD pipeline after CDF deployment

| Task | Duration | Result |
|---|---|---|
| Ingestion | 10m 41s | Succeeded |
| Transformation | 1m 18s | Succeeded |
| Aggregation | 11m 56s | Succeeded |
| Validation | 1m 25s | Succeeded |

The task-duration sum is not a measured wall-clock duration. MERGE history confirms target writes, not checkpoint reuse or a quantified reduction in scanned data. Standard validation and the 15 post-run checks passed; full historical validation and optional Parquet validation are not claimed for this run.

## Acceptance matrix

These are expected outcomes, not blanket claims of executed tests.

| Scenario | Expected outcome |
|---|---|
| Initial and incremental arrival | New records processed using durable state |
| No new input | Business outputs remain unchanged |
| Duplicate/conflicting events | No duplicate business rows; conflicts quarantined |
| Late dimension event | Correct historical intervals and affected sales enrichment |
| Invalid/rescued input | Quarantined or handled according to quality policy |
| Missing dimension | Pending sale remains traceable and resolves when matching data arrives |
| Update/delete | Affected Gold records and obsolete reporting groups synchronized |
| Retry | Existing checkpoints preserved; no duplicate business results |
| Full reconciliation | Historical expected outputs match persisted outputs |
| PROD acceptance | All four tasks succeed and reconciliation passes |

Retain run identifiers, task outcomes, migration status and reconciliation results. Do not publish unredacted infrastructure or identity screenshots.

## Runtime evidence

### PROD standard validation

![Pipeline validation](screenshots/157_PROD_Pipeline_Validation_Success.png)

### PROD reconciliation

![Reconciliation results](screenshots/159_PROD_Reconciliation_Success.png)

### Gold Delta history

![Gold MERGE history](screenshots/160_PROD_Incremental_Gold_Merge_History.png)
