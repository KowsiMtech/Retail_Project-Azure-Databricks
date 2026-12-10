SELECT * FROM retail_sales_v2_dev.metadata.incremental_state;
SELECT * FROM retail_sales_v2_dev.metadata.audit_table ORDER BY event_time DESC;
SELECT * FROM retail_sales_v2_dev.quarantine.pending_sales;
