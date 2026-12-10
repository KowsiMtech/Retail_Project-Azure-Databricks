CREATE TABLE IF NOT EXISTS retail_sales_v2_dev.metadata.audit_table (
    run_id STRING,
    stage STRING,
    status STRING,
    dataset STRING,
    row_count BIGINT,
    error_type STRING,
    event_time TIMESTAMP,
    error_code STRING,
    error_message STRING
)
USING DELTA;
