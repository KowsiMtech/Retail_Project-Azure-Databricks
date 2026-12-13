# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Incremental Load

# COMMAND ----------

import sys
from pathlib import Path
from pyspark.sql import functions as F

notebook_path = (
    dbutils.notebook.entry_point.getDbutils()
    .notebook().getContext().notebookPath().get()
)

sys.path.insert(
    0, str(Path("/Workspace" + notebook_path).parent.parent)
)

from src.config import Config
from src.sample import generate

cfg = Config(
    "stretailplatformdev001",
    "retail_sales_v2_dev",
    "retail-dev-secrets"
)

spark.conf.set("spark.sql.session.timeZone", "UTC")

dbutils.widgets.text("demo_event", "6")
event = int(dbutils.widgets.get("demo_event"))

if event < 6:
    raise ValueError("Legacy batches 1-5 are reserved for migration")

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
# MAGIC Late-arriving dimension testing

# COMMAND ----------

import sys
from pathlib import Path
from pyspark.sql import functions as F

notebook_path = (
    dbutils.notebook.entry_point.getDbutils()
    .notebook().getContext().notebookPath().get()
)

project_root = str(Path("/Workspace" + notebook_path).parent.parent)

if project_root not in sys.path:
    sys.path.insert(0, project_root)

from src.config import Config
from src.sample import generate

cfg = Config(
    "stretailplatformdev001",
    "retail_sales_v2_dev",
    "retail-dev-secrets"
)

spark.conf.set("spark.sql.session.timeZone", "UTC")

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

from pyspark.sql import functions as F
from src.sample import generate

spark.conf.set("spark.sql.session.timeZone", "UTC")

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
# MAGIC Publish controlled data quality test events

# COMMAND ----------

import sys
from pathlib import Path
from pyspark.sql import functions as F

notebook_path = (
    dbutils.notebook.entry_point.getDbutils()
    .notebook().getContext().notebookPath().get()
)

project_root = str(Path("/Workspace" + notebook_path).parent.parent)

if project_root not in sys.path:
    sys.path.insert(0, project_root)

from src.config import Config
from src.sample import generate

cfg = Config(
    "stretailplatformdev001",
    "retail_sales_v2_dev",
    "retail-dev-secrets"
)

spark.conf.set("spark.sql.session.timeZone", "UTC")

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
# MAGIC Generate Controlled Recovery Test Data

# COMMAND ----------

from pyspark.sql import functions as F
from src.sample import generate

assert cfg.catalog == "retail_sales_v2_dev", "DEV environment only"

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
# MAGIC Inject Controlled Failure

# COMMAND ----------

from pyspark.sql import functions as F
from src.audit import micro_batch
from src.incremental import process_events, table, audited

assert cfg.catalog == "retail_sales_v2_dev", "DEV environment only"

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
# MAGIC SELECT 'Event Ledger' AS layer, COUNT(*) AS row_count
# MAGIC FROM retail_sales_v2_dev.raw.sales_events
# MAGIC WHERE SaleID = 9010
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Silver' AS layer, COUNT(*) AS row_count
# MAGIC FROM retail_sales_v2_dev.sales_reporting.sales
# MAGIC WHERE SaleID = 9010;