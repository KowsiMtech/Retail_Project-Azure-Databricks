-- Register existing Gold layer Delta outputs in Unity Catalog.

CREATE TABLE IF NOT EXISTS retail_sales_v2_dev.aggregated.sales_summary
USING DELTA
LOCATION 'abfss://processed@stretailplatformdev001.dfs.core.windows.net/retail_sales_v2_dev/incremental/sales_summary/delta';

CREATE TABLE IF NOT EXISTS retail_sales_v2_dev.aggregated.top_customers
USING DELTA
LOCATION 'abfss://processed@stretailplatformdev001.dfs.core.windows.net/retail_sales_v2_dev/incremental/top_customers/delta';

CREATE TABLE IF NOT EXISTS retail_sales_v2_dev.aggregated.top_products
USING DELTA
LOCATION 'abfss://processed@stretailplatformdev001.dfs.core.windows.net/retail_sales_v2_dev/incremental/top_products/delta';

