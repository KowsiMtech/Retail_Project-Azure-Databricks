-- =====================================================
-- Project : Retail Data Engineering Platform
-- Purpose : Initialize logical data schemas
-- =====================================================

CREATE SCHEMA IF NOT EXISTS ${catalog}.raw
COMMENT 'Raw source data and incremental change events';

CREATE SCHEMA IF NOT EXISTS ${catalog}.processed
COMMENT 'Validated, cleansed and transformed retail data, including historical dimensions';

CREATE SCHEMA IF NOT EXISTS ${catalog}.aggregated
COMMENT 'Business aggregations, analytical datasets and reporting views';

CREATE SCHEMA IF NOT EXISTS ${catalog}.quarantine
COMMENT 'Rejected records and data quality validation failures';

CREATE SCHEMA IF NOT EXISTS ${catalog}.metadata
COMMENT 'Pipeline control and execution audit';