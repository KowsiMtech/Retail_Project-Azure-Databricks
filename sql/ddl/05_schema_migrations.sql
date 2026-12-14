-- =====================================================
-- Project : Retail Data Engineering Platform
-- Purpose : Track versioned database schema migrations
-- =====================================================

CREATE TABLE IF NOT EXISTS ${catalog}.metadata.schema_migrations (
    migration_id STRING NOT NULL,
    script_name STRING NOT NULL,
    checksum STRING NOT NULL,
    status STRING NOT NULL,
    started_at TIMESTAMP NOT NULL,
    completed_at TIMESTAMP,
    applied_by STRING,
    git_commit STRING,
    execution_id STRING NOT NULL,
    error_message STRING
)
USING DELTA
COMMENT 'Execution history and version tracking for database schema migrations';