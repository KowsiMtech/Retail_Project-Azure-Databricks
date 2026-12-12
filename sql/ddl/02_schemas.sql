-- =====================================================
-- Project     : Retail Data Engineering Platform
-- Environment : DEV
-- Purpose     : Create logical schemas for retail workloads
-- Prerequisite: Retail DEV catalog
-- =====================================================


-- Raw ingestion layer

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.raw
COMMENT 'Raw source data and incremental change events';


-- Processed data layer

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.processed
COMMENT 'Validated, cleansed and transformed retail data, including historical dimensions';


-- Aggregated data layer

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.aggregated
COMMENT 'Business aggregations, analytical datasets and reporting views';


-- Data quality quarantine

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.quarantine
COMMENT 'Rejected records and data quality validation failures';


-- Operational metadata

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.metadata
COMMENT 'Pipeline control and execution audit';