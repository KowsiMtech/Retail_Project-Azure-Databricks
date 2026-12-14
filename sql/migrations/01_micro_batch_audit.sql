-- =====================================================
-- Project   : Retail Data Engineering Platform
-- Migration : 001
-- Purpose   : Extend audit schema for micro-batch tracking
-- =====================================================

ALTER TABLE ${catalog}.metadata.audit_table
ADD COLUMNS (
    micro_batch_id BIGINT,
    query_id STRING
);