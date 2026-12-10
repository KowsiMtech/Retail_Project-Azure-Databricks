-- =====================================================
-- Project     : Retail Data Engineering Platform
-- Environment : DEV
-- Purpose     : Create the Retail DEV Unity Catalog
-- Prerequisite: Managed storage external location
-- =====================================================

CREATE CATALOG IF NOT EXISTS retail_sales_v2_dev
MANAGED LOCATION
'abfss://uc-managed@stretailplatformdev001.dfs.core.windows.net/retail_sales_v2_dev/'
COMMENT 'Retail Data Engineering Platform - DEV Environment';

