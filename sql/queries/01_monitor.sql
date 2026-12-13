SELECT * FROM retail_sales_v2_dev.metadata.audit_table ORDER BY event_time DESC;
SELECT COUNT(*) FROM retail_sales_v2_dev.raw.customers_bronze;
SELECT COUNT(*) FROM retail_sales_v2_dev.raw.products_bronze;
SELECT COUNT(*) FROM retail_sales_v2_dev.raw.sales_bronze;
SELECT * FROM retail_sales_v2_dev.quarantine.pending_sales;

SELECT run_id, dataset, query_id, micro_batch_id, status, error_message, event_time
FROM retail_sales_v2_dev.metadata.audit_table
WHERE micro_batch_id IS NOT NULL ORDER BY event_time DESC;
