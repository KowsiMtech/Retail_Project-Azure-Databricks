-- =====================================================
-- Project   : Retail Data Engineering Platform
-- Migration : 005
-- Purpose   : Enable incremental Gold aggregations
-- =====================================================

ALTER TABLE ${catalog}.aggregated.sales_summary
SET TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true'
);


CREATE TABLE IF NOT EXISTS ${catalog}.aggregated.customer_revenue (
    CustomerID INT,
    CustomerName STRING,
    Revenue DOUBLE
)
USING DELTA
LOCATION 'abfss://processed@${account}.dfs.core.windows.net/${catalog}/incremental/customer_revenue/delta';