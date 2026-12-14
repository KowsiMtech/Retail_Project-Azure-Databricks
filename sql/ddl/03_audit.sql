-- =====================================================
-- Project : Retail Data Engineering Platform
-- Purpose : Initialize pipeline execution audit table
-- =====================================================

CREATE TABLE IF NOT EXISTS ${catalog}.metadata.audit_table (
    run_id STRING,
    stage STRING,
    status STRING,
    dataset STRING,
    row_count BIGINT,
    error_type STRING,
    event_time TIMESTAMP,
    error_code STRING,
    error_message STRING,
    micro_batch_id BIGINT,
    query_id STRING
)
USING DELTA;