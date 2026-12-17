-- =====================================================
-- Project   : Retail Data Engineering Platform
-- Migration : 003
-- Purpose   : Initialize Data Quality metadata tables
-- =====================================================

CREATE TABLE IF NOT EXISTS ${catalog}.metadata.dq_rules (
    rule_id STRING NOT NULL,
    rule_version INT NOT NULL,
    dataset_name STRING NOT NULL,
    column_name STRING NOT NULL,
    rule_type STRING NOT NULL,
    operator STRING,
    rule_value STRING,
    description STRING NOT NULL,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL
)
USING DELTA;


CREATE TABLE IF NOT EXISTS ${catalog}.metadata.dq_rule_results (
    result_id STRING NOT NULL,
    run_id STRING NOT NULL,
    query_id STRING NOT NULL,
    micro_batch_id BIGINT NOT NULL,
    dataset_name STRING NOT NULL,
    rule_id STRING NOT NULL,
    rule_version INT NOT NULL,
    evaluated_count BIGINT NOT NULL,
    passed_count BIGINT NOT NULL,
    failed_count BIGINT NOT NULL,
    executed_at TIMESTAMP NOT NULL
)
USING DELTA;


CREATE TABLE IF NOT EXISTS ${catalog}.metadata.dq_batch_rules (
    snapshot_id STRING NOT NULL,
    query_id STRING NOT NULL,
    micro_batch_id BIGINT NOT NULL,
    dataset_name STRING NOT NULL,
    rules_json STRING NOT NULL,
    rules_checksum STRING NOT NULL,
    created_at TIMESTAMP NOT NULL
)
USING DELTA;