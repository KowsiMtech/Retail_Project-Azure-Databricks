# Validation and Acceptance Criteria

## Test Strategy

The retail pipeline is validated through automated Python tests, local Delta Lake integration tests and Databricks runtime acceptance tests. Runtime checks cover platform-specific streaming behavior, durable state and business reporting accuracy.

## Automated Testing

| Test area | Coverage |
| --- | --- |
| Configuration | Environment-specific paths and table identifiers |
| Data quality | Payload validation and reconciliation |
| Incremental processing | Event processing and duplicate handling |
| Audit | Error classification, sanitization and audit persistence |
| Integration | Delta Lake audit writes and failure handling |

```bash
ruff check .
python -m pytest -q
```

## Runtime Acceptance Matrix

| Scenario | Expected outcome |
| --- | --- |
| Initial ingestion | Available source files are persisted in Bronze |
| Incremental arrival | Newly discovered files are processed using existing checkpoints |
| No new input | Business outputs and Bronze counts remain unchanged |
| Duplicate events | Duplicate arrivals do not create duplicate business records |
| SCD Type 1 | Current state reflects the latest valid event |
| SCD Type 2 | Historical changes produce valid effective intervals and one current version per key |
| Late-arriving events | Historical intervals are reconstructed without incorrectly replacing newer current state |
| Invalid payload | Invalid records are quarantined and excluded from curated business records |
| Unexpected source fields | Rescued payloads are retained for investigation |
| Conflicting events | Conflicting same-key, same-timestamp payloads are quarantined |
| Historical sales enrichment | Customer attributes and product price correspond to the sale date |
| Pending sales | Unmatched transactions remain traceable for subsequent processing |
| Transformation failure and retry | Retry uses the existing checkpoint without duplicating persisted business events |
| Aggregation retry | Published outputs are reconstructed from durable Silver state |
| Output reconciliation | Delta and Parquet outputs match expected reporting results |
| Audit verification | Stage and applicable micro-batch execution attempts are traceable |
| Automated job execution | All four tasks complete under the configured service principal and compute |

## Release Acceptance

A deployment is accepted when automated checks pass, the bundle validates successfully, the configured execution identity completes the end-to-end job, and runtime reconciliation confirms the expected business results.

Runtime evidence should include the job run identifier, execution identity, task outcomes, relevant table counts, historical dimension checks, quarantine results and audit records. Preserve checkpoint state during recovery tests.

The matrix defines expected outcomes; it is not a blanket certification that every scenario has passed in every environment.
