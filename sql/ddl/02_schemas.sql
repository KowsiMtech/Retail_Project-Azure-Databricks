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
COMMENT 'Validated, cleansed and transformed business data';


-- Aggregated data layer

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.aggregated
COMMENT 'Dimensional models, fact tables and business aggregations';


-- Data quality quarantine

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.quarantine
COMMENT 'Rejected records and data quality validation failures';


-- Operational metadata

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.metadata
COMMENT 'Pipeline control and execution audit';


-- Business reporting

CREATE SCHEMA IF NOT EXISTS retail_sales_v2_dev.sales_reporting
COMMENT 'Business-facing reporting views and analytical datasets';

