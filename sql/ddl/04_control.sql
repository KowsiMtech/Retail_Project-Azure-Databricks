CREATE TABLE IF NOT EXISTS retail_sales_v2_dev.metadata.incremental_state (
    batch_id BIGINT NOT NULL, run_id STRING, completed_at TIMESTAMP
) USING DELTA;
INSERT INTO retail_sales_v2_dev.metadata.incremental_state
SELECT 0, NULL, NULL WHERE NOT EXISTS (
    SELECT 1 FROM retail_sales_v2_dev.metadata.incremental_state
);
