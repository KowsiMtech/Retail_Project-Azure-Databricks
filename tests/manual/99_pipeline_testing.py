# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Retail V2 - Manual integration evidence and controlled scenarios
# MAGIC Default `read_only` mode only inspects existing DEV data. For a new scenario select exactly one action and set confirmation to `DEV_WRITE`. Run publishing before ingestion; run failure injection only after ingesting an unprocessed recovery record. Historical demo folders are immutable; do not delete checkpoints or republish existing folders. Existing evidence does not require rerunning.

# COMMAND ----------

import sys
from pathlib import Path
from pyspark.sql import functions as F

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, str(Path("/Workspace" + notebook_path).parent.parent.parent))
from src.config import Config
from src.sample import generate
from src.audit import micro_batch
from src.incremental import process_events, table, audited

cfg = Config()
if cfg.catalog != "retail_sales_v2_dev":
    raise ValueError("DEV only")
spark.conf.set("spark.sql.session.timeZone", "UTC")
dbutils.widgets.dropdown("action", "read_only", ["read_only", "publish_6", "publish_7", "publish_8", "publish_9", "publish_10", "inject_failure"])
dbutils.widgets.text("confirmation", "")
action = dbutils.widgets.get("action")
if action != "read_only" and dbutils.widgets.get("confirmation") != "DEV_WRITE":
    raise ValueError("Explicit DEV_WRITE confirmation required")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish 6

# COMMAND ----------

if action == "publish_6" and dbutils.widgets.get("confirmation") == "DEV_WRITE":
    for dataset_name in ('customers', 'products', 'sales'):
        parent = cfg.path("raw", f"landing/{dataset_name}")
        dbutils.fs.mkdirs(parent)
        if any(x.name.rstrip("/") == "demo_6" for x in dbutils.fs.ls(parent)):
            raise ValueError(f"Historical source already exists: {parent}/demo_6")
    event = 6
    for name, df in generate(spark).items():

        parent = cfg.path("raw", f"landing/{name}")
        folder = f"demo_{event}"
        path = f"{parent}/{folder}"

        dbutils.fs.mkdirs(parent)

        if any(
            item.name.rstrip("/") == folder
            for item in dbutils.fs.ls(parent)
        ):
            raise ValueError(f"Source event already exists: {path}")

        if name == "customers":
            df = (
                df.filter("CustomerID = 1")
                .withColumn("City", F.lit("Vancouver"))
            )

        elif name == "products":
            df = (
                df.filter("ProductID = 1")
                .withColumn("Price", F.lit(15.0))
            )

        else:
            df = (
                df.filter("SaleID = 1")
                .withColumn("SaleID", F.lit(1000 + event))
            )

        df = (
            df.withColumn("UpdatedAt", F.current_timestamp())
            .withColumn("BatchID", F.lit(None).cast("long"))
        )

        df.write.mode("append").json(path)

        print(f"PUBLISHED: {name}")
        print(f"Landing path: {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish 7

# COMMAND ----------

if action == "publish_7" and dbutils.widgets.get("confirmation") == "DEV_WRITE":
    for dataset_name in ('customers', 'products'):
        parent = cfg.path("raw", f"landing/{dataset_name}")
        dbutils.fs.mkdirs(parent)
        if any(x.name.rstrip("/") == "demo_7" for x in dbutils.fs.ls(parent)):
            raise ValueError(f"Historical source already exists: {parent}/demo_7")
    event = 7
    effective_date = "2026-01-15 00:00:00"

    for name, df in generate(spark).items():

        if name == "customers":
            df = (
                df.filter("CustomerID = 1")
                .withColumn("City", F.lit("Edmonton"))
            )

        elif name == "products":
            df = (
                df.filter("ProductID = 1")
                .withColumn("Price", F.lit(6.0))
            )

        else:
            continue

        df = (
            df.withColumn(
                "UpdatedAt",
                F.to_timestamp(F.lit(effective_date))
            )
            .withColumn("BatchID", F.lit(None).cast("long"))
        )

        parent = cfg.path("raw", f"landing/{name}")
        folder = f"demo_{event}"
        path = f"{parent}/{folder}"

        if any(
            item.name.rstrip("/") == folder
            for item in dbutils.fs.ls(parent)
        ):
            raise ValueError(f"Source already exists: {path}")

        df.write.mode("append").json(path)

        print(f"PUBLISHED: {name}")
        print(f"Effective date: {effective_date}")
        print(f"Landing path: {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish 8

# COMMAND ----------

if action == "publish_8" and dbutils.widgets.get("confirmation") == "DEV_WRITE":
    df = (
        generate(spark)["sales"]
        .filter("SaleID = 1")
        .withColumn("SaleID", F.lit(1008))
        .withColumn("CustomerID", F.lit(1))
        .withColumn("ProductID", F.lit(1))
        .withColumn("Quantity", F.lit(2))
        .withColumn("SaleDate", F.lit("2026-01-20").cast("date"))
        .withColumn("UpdatedAt", F.current_timestamp())
        .withColumn("BatchID", F.lit(None).cast("long"))
    )

    parent = cfg.path("raw", "landing/sales")
    folder = "demo_8"
    path = f"{parent}/{folder}"

    if any(
        item.name.rstrip("/") == folder
        for item in dbutils.fs.ls(parent)
    ):
        raise ValueError(f"Source already exists: {path}")

    df.write.mode("append").json(path)

    print("PUBLISHED: Historical sales event")
    print(f"Landing path: {path}")

    display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish 9

# COMMAND ----------

if action == "publish_9" and dbutils.widgets.get("confirmation") == "DEV_WRITE":
    for dataset_name in ('customers', 'products', 'sales'):
        parent = cfg.path("raw", f"landing/{dataset_name}")
        dbutils.fs.mkdirs(parent)
        if any(x.name.rstrip("/") == "demo_9" for x in dbutils.fs.ls(parent)):
            raise ValueError(f"Historical source already exists: {parent}/demo_9")
    event = 9
    effective_date = "2026-12-12 00:00:00"

    for name, df in generate(spark).items():

        if name == "customers":

            valid = (
                df.filter("CustomerID = 1")
                .withColumn("CustomerID", F.lit(9001))
            )

            invalid_email = (
                valid.withColumn("CustomerID", F.lit(9002))
                .withColumn("Email", F.lit("invalid-email"))
            )

            null_id = valid.withColumn(
                "CustomerID", F.lit(None).cast("int")
            )

            rescued = (
                valid.withColumn("CustomerID", F.lit(9003))
                .withColumn("UnexpectedField", F.lit("schema_test"))
            )

            test_df = (
                valid.unionByName(valid)
                .unionByName(invalid_email)
                .unionByName(null_id)
                .unionByName(rescued, allowMissingColumns=True)
            )

        elif name == "products":

            valid = (
                df.filter("ProductID = 1")
                .withColumn("ProductID", F.lit(9001))
            )

            invalid = (
                valid.withColumn("ProductID", F.lit(9002))
                .withColumn("Price", F.lit(-10.0))
            )

            test_df = (
                valid.unionByName(valid)
                .unionByName(invalid)
            )

        else:

            valid = (
                df.filter("SaleID = 1")
                .withColumn("SaleID", F.lit(9001))
            )

            invalid = (
                valid.withColumn("SaleID", F.lit(9002))
                .withColumn("Quantity", F.lit(-5))
            )

            test_df = (
                valid.unionByName(valid)
                .unionByName(invalid)
            )

        test_df = (
            test_df
            .withColumn(
                "UpdatedAt",
                F.to_timestamp(F.lit(effective_date))
            )
            .withColumn("BatchID", F.lit(None).cast("long"))
        )

        parent = cfg.path("raw", f"landing/{name}")
        folder = f"demo_{event}"
        path = f"{parent}/{folder}"

        if any(
            item.name.rstrip("/") == folder
            for item in dbutils.fs.ls(parent)
        ):
            raise ValueError(f"Source already exists: {path}")

        test_df.write.mode("append").json(path)

        print(f"PUBLISHED: {name}")
        print(f"Landing path: {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish 10

# COMMAND ----------

if action == "publish_10" and dbutils.widgets.get("confirmation") == "DEV_WRITE":
    path = cfg.path("raw", "landing/sales/demo_10")
    parent = cfg.path("raw", "landing/sales")

    if any(
        item.name.rstrip("/") == "demo_10"
        for item in dbutils.fs.ls(parent)
    ):
        raise ValueError(f"Test source already exists: {path}")

    df = (
        generate(spark)["sales"]
        .filter(F.col("SaleID") == 1)
        .withColumn("SaleID", F.lit(9010))
        .withColumn("CustomerID", F.lit(1))
        .withColumn("ProductID", F.lit(1))
        .withColumn("Quantity", F.lit(3))
        .withColumn("SaleDate", F.lit("2026-02-01").cast("date"))
        .withColumn("UpdatedAt", F.lit("2026-12-12 01:00:00").cast("timestamp"))
        .withColumn("BatchID", F.lit(10).cast("long"))
    )

    df.write.mode("append").json(path)

    print("PUBLISHED: Controlled recovery test record")
    print(f"Landing path: {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inject Failure

# COMMAND ----------

if action == "inject_failure" and dbutils.widgets.get("confirmation") == "DEV_WRITE":
    if spark.table(cfg.table("sales")).filter("SaleID = 9010").limit(1).count():
        raise ValueError("Recovery record already processed; do not repeat historical failure")
    if not spark.table(table(cfg, "raw", "sales_bronze")).filter("SaleID = 9010").limit(1).count():
        raise ValueError("Ingest recovery record first")
    recovery_run_id = "autoloader_recovery_failure_001"
    dataset = "sales"

    checkpoint = cfg.path(
        "raw",
        f"autoloader/silver/{dataset}"
    )

    def controlled_failure(df, epoch):
        with micro_batch(
            df.sparkSession,
            cfg,
            recovery_run_id,
            dataset,
            epoch,
            checkpoint,
            None
        ):
            if not df.isEmpty():
                process_events(
                    df.sparkSession,
                    cfg,
                    dataset,
                    df
                )

                if not df.filter(F.col("SaleID") == 9010).isEmpty():
                    raise RuntimeError(
                        "CONTROLLED_TEST_FAILURE_AFTER_DELTA_WRITES"
                    )

    with audited(
        spark,
        cfg,
        recovery_run_id,
        "02_transformation"
    ):
        query = (
            spark.readStream
            .table(table(cfg, "raw", "sales_bronze"))
            .writeStream
            .foreachBatch(controlled_failure)
            .option("checkpointLocation", checkpoint)
            .trigger(availableNow=True)
            .start()
        )

        query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read-only evidence
# MAGIC Historical expected values apply to the completed demo sequence, not arbitrary future data. Review outputs; these queries do not assert a new run passed.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SaleID,
# MAGIC     CustomerID,
# MAGIC     ProductID,
# MAGIC     Quantity,
# MAGIC     SaleDate,
# MAGIC     UpdatedAt,
# MAGIC     _source_file
# MAGIC FROM retail_sales_v2_dev.raw.sales_bronze
# MAGIC WHERE SaleID = 9010;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'customers' AS dataset, COUNT(*) AS row_count
# MAGIC FROM retail_sales_v2_dev.raw.customers_bronze
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'products', COUNT(*)
# MAGIC FROM retail_sales_v2_dev.raw.products_bronze
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'sales', COUNT(*)
# MAGIC FROM retail_sales_v2_dev.raw.sales_bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SaleID,
# MAGIC     CustomerID,
# MAGIC     ProductID,
# MAGIC     Quantity,
# MAGIC     SaleDate,
# MAGIC     _source_file
# MAGIC FROM retail_sales_v2_dev.raw.sales_bronze
# MAGIC WHERE SaleID IN (1008, 9001, 9002)
# MAGIC ORDER BY SaleID;

# COMMAND ----------

display(dbutils.fs.ls(cfg.path("raw", "autoloader")))

# COMMAND ----------

display(dbutils.fs.ls(cfg.path("raw", "autoloader/bronze")))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'Event Ledger' AS layer, COUNT(*) AS row_count
# MAGIC FROM retail_sales_v2_dev.raw.sales_events
# MAGIC WHERE SaleID = 9010
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Silver' AS layer, COUNT(*) AS row_count
# MAGIC FROM retail_sales_v2_dev.processed.sales
# MAGIC WHERE SaleID = 9010;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CustomerID,
# MAGIC     UpdatedAt,
# MAGIC     _reason,
# MAGIC     _rescued_data
# MAGIC FROM retail_sales_v2_dev.quarantine.customers_invalid_autoloader
# MAGIC WHERE _reason = 'RESCUED_DATA'
# MAGIC   AND UpdatedAt = TIMESTAMP '2026-12-12 00:00:00';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT SaleID, CustomerID, ProductID, SaleDate, Quantity
# MAGIC FROM retail_sales_v2_dev.processed.sales
# MAGIC WHERE SaleDate >= DATE '2026-01-15'
# MAGIC   AND SaleDate < DATE '2026-02-01'
# MAGIC   AND (CustomerID = 1 OR ProductID = 1);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ProductID, ProductName, Price, UpdatedAt
# MAGIC FROM retail_sales_v2_dev.processed.products
# MAGIC WHERE ProductID = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.processed.sales
# MAGIC WHERE SaleID = 1006;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     run_id,
# MAGIC     dataset,
# MAGIC     micro_batch_id,
# MAGIC     status,
# MAGIC     event_time
# MAGIC FROM retail_sales_v2_dev.metadata.audit_table
# MAGIC WHERE stage = '02_transformation_micro_batch'
# MAGIC ORDER BY event_time DESC
# MAGIC LIMIT 6;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT CustomerID, City, EffectiveFrom, EffectiveTo, IsCurrent
# MAGIC FROM retail_sales_v2_dev.processed.customers_history
# MAGIC WHERE CustomerID = 1
# MAGIC ORDER BY EffectiveFrom;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ProductID, Price, EffectiveFrom, EffectiveTo, IsCurrent
# MAGIC FROM retail_sales_v2_dev.processed.products_history
# MAGIC WHERE ProductID = 1
# MAGIC ORDER BY EffectiveFrom;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SaleID,
# MAGIC     SaleDate,
# MAGIC     CustomerID,
# MAGIC     City,
# MAGIC     ProductID,
# MAGIC     Price,
# MAGIC     Quantity,
# MAGIC     TotalAmount
# MAGIC FROM retail_sales_v2_dev.aggregated.sales_summary
# MAGIC WHERE SaleID = 9010;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     SaleID,
# MAGIC     SaleDate,
# MAGIC     CustomerID,
# MAGIC     City,
# MAGIC     ProductID,
# MAGIC     Price,
# MAGIC     Quantity,
# MAGIC     TotalAmount
# MAGIC FROM retail_sales_v2_dev.aggregated.sales_summary
# MAGIC WHERE SaleID IN (1008, 9001, 9002)
# MAGIC ORDER BY SaleID;

# COMMAND ----------

display(dbutils.fs.ls(cfg.path("processed", "incremental")))

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY retail_sales_v2_dev.aggregated.sales_summary LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     stage,
# MAGIC     dataset,
# MAGIC     micro_batch_id,
# MAGIC     status,
# MAGIC     event_time
# MAGIC FROM retail_sales_v2_dev.metadata.audit_table
# MAGIC WHERE run_id = 'autoloader_recovery_retry_001'
# MAGIC ORDER BY event_time;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     stage,
# MAGIC     dataset,
# MAGIC     micro_batch_id,
# MAGIC     status,
# MAGIC     error_type,
# MAGIC     LEFT(error_message, 200) AS error_message
# MAGIC FROM retail_sales_v2_dev.metadata.audit_table
# MAGIC WHERE run_id = 'autoloader_recovery_failure_001'
# MAGIC ORDER BY event_time;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'customers' AS dataset, _reason, COUNT(*) AS row_count FROM retail_sales_v2_dev.quarantine.customers_invalid_autoloader WHERE UpdatedAt = TIMESTAMP '2026-12-12 00:00:00' GROUP BY _reason
# MAGIC UNION ALL SELECT 'products', _reason, COUNT(*) FROM retail_sales_v2_dev.quarantine.products_invalid_autoloader WHERE UpdatedAt = TIMESTAMP '2026-12-12 00:00:00' GROUP BY _reason
# MAGIC UNION ALL SELECT 'sales', _reason, COUNT(*) FROM retail_sales_v2_dev.quarantine.sales_invalid_autoloader WHERE UpdatedAt = TIMESTAMP '2026-12-12 00:00:00' GROUP BY _reason;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT SaleID, SaleDate, City, Price, Quantity, TotalAmount
# MAGIC FROM retail_sales_v2_dev.aggregated.sales_summary
# MAGIC WHERE SaleID IN (1006,1008,9001,9002,9010) ORDER BY SaleID;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT run_id, stage, dataset, micro_batch_id, status, error_type, event_time
# MAGIC FROM retail_sales_v2_dev.metadata.audit_table
# MAGIC WHERE run_id IN ('autoloader_idempotency_001','autoloader_recovery_failure_001','autoloader_recovery_retry_001')
# MAGIC ORDER BY event_time;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'customers' AS dataset, COUNT(*) AS rows, COUNT(DISTINCT EventID) AS unique_events FROM retail_sales_v2_dev.raw.customers_events WHERE CustomerID = 9001
# MAGIC UNION ALL SELECT 'products', COUNT(*), COUNT(DISTINCT EventID) FROM retail_sales_v2_dev.raw.products_events WHERE ProductID = 9001
# MAGIC UNION ALL SELECT 'sales', COUNT(*), COUNT(DISTINCT EventID) FROM retail_sales_v2_dev.raw.sales_events WHERE SaleID IN (9001,9010);

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH expected AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS sales_count,
# MAGIC         ROUND(SUM(ROUND(s.Quantity * p.Price, 2)), 2) AS revenue
# MAGIC     FROM retail_sales_v2_dev.processed.sales s
# MAGIC     INNER JOIN retail_sales_v2_dev.processed.products_history p
# MAGIC         ON s.ProductID = p.ProductID
# MAGIC         AND s.SaleDate >= p.EffectiveFrom
# MAGIC         AND (
# MAGIC             s.SaleDate < p.EffectiveTo
# MAGIC             OR p.EffectiveTo IS NULL
# MAGIC         )
# MAGIC     WHERE s.SaleID BETWEEN 10000 AND 10999
# MAGIC ),
# MAGIC actual AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS sales_count,
# MAGIC         ROUND(SUM(TotalAmount), 2) AS revenue
# MAGIC     FROM retail_sales_v2_dev.aggregated.sales_summary
# MAGIC     WHERE SaleID BETWEEN 10000 AND 10999
# MAGIC )
# MAGIC SELECT
# MAGIC     e.sales_count AS expected_sales,
# MAGIC     a.sales_count AS actual_sales,
# MAGIC     e.revenue AS expected_revenue,
# MAGIC     a.revenue AS actual_revenue,
# MAGIC     ROUND(a.revenue - e.revenue, 2) AS revenue_difference,
# MAGIC     CASE
# MAGIC         WHEN e.sales_count = 1000
# MAGIC          AND a.sales_count = 1000
# MAGIC          AND e.revenue = a.revenue
# MAGIC         THEN 'PASSED'
# MAGIC         ELSE 'FAILED'
# MAGIC     END AS validation_status
# MAGIC FROM expected e
# MAGIC CROSS JOIN actual a;