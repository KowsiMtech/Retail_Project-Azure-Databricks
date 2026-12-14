-- =====================================================
-- Project   : Retail Data Engineering Platform
-- Migration : 002
-- Purpose   : Initialize Gold external Delta tables
-- =====================================================

CREATE TABLE IF NOT EXISTS ${catalog}.aggregated.sales_summary (
    SaleID INT,
    CustomerID INT,
    ProductID INT,
    Quantity INT,
    SaleDate DATE,
    CustomerName STRING,
    City STRING,
    Email STRING,
    RegistrationDate DATE,
    ProductName STRING,
    Category STRING,
    Price DOUBLE,
    TotalAmount DOUBLE
)
USING DELTA
LOCATION 'abfss://processed@${account}.dfs.core.windows.net/${catalog}/incremental/sales_summary/delta';


CREATE TABLE IF NOT EXISTS ${catalog}.aggregated.top_customers (
    CustomerID INT,
    CustomerName STRING,
    Revenue DOUBLE
)
USING DELTA
LOCATION 'abfss://processed@${account}.dfs.core.windows.net/${catalog}/incremental/top_customers/delta';


CREATE TABLE IF NOT EXISTS ${catalog}.aggregated.top_products (
    ProductID INT,
    ProductName STRING,
    UnitsSold BIGINT,
    Revenue DOUBLE
)
USING DELTA
LOCATION 'abfss://processed@${account}.dfs.core.windows.net/${catalog}/incremental/top_products/delta';