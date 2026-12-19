# Operations and recovery

## Release workflow

Review code and contracts, pass CI, merge approved changes, deploy the validated artifact to DEV, review runtime results, then approve PROD promotion. Run PROD processing in a controlled window after deployment. Confirm the environment before every operation.

## Controlled PROD execution

After the approved PROD deployment and database migration workflow succeeds, open the PROD workspace, select Jobs & Pipelines, open the retail sales pipeline and choose Run now. Do not manually rerun the database deployment job merely to start processing. DEV processing is triggered automatically by the deployment workflow; PROD processing is deliberately separate.

The 18 December 2026 PROD database deployment rerun skipped migrations 001–005 and verified 32 active DQ rules. The subsequent manually triggered data pipeline and read-only reconciliation succeeded. A database deployment rerun is not evidence of a data pipeline run. The reason Bundle #23 detected migration work has not been independently established.

## Post-run checks

Inspect job status and task logs; review stage and micro-batch audit attempts, DQ results and quarantine; reconcile Silver sales against Gold plus pending; check dimension history and report keys/totals. Run full validation for major changes, suspected discrepancies or recovery. Use read-only queries and stop interactive compute when finished.

## Recovery guidance

| Symptom | Response |
|---|---|
| Migration permission failure | Verify execution identity, catalog and external location privileges; apply least privilege and retry failed deployment |
| Ingestion or transformation failure | Inspect failed stage and audit; correct cause and retry with existing checkpoints |
| Gold failure | Inspect CDF availability, target state and failed task; preserve checkpoints and use supported job repair/retry |
| Reconciliation mismatch | Investigate affected keys, pending records, dimension intervals and audit before declaring acceptance |
| CDF history unavailable | Stop normal retries; assess retention and recovery from consistent source state; plan controlled rebuild in DEV first |
| Contract incompatibility | Resolve version and runtime schema changes in a reviewed PR; do not bypass CI |

Never manually edit streaming offsets, delete checkpoints, truncate business tables or remove failed migration attempts as a routine fix. A controlled rebuild or rollback requires explicit impact analysis and approval. Automated rollback and disaster-recovery certification are not claimed.

After successful reconciliation, terminate idle all-purpose compute; do not terminate compute supporting an active job. Preserve checkpoints and verify reuse during the next planned run rather than launching an unnecessary run solely for evidence.
