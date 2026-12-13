-- Run once against existing DEV audit table before deploying updated code.
-- Inspect DESCRIBE TABLE first; skip columns already present.
ALTER TABLE retail_sales_v2_dev.metadata.audit_table ADD COLUMNS (
    micro_batch_id BIGINT,
    query_id STRING
);

-- Purpose: Extend audit schema for micro-batch tracking.
-- Migration: Manual incremental to Auto Loader.

ALTER TABLE retail_sales_v2_dev.metadata.audit_table
ADD COLUMNS (
    micro_batch_id BIGINT,
    query_id STRING
);