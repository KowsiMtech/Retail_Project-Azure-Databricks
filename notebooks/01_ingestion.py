# Databricks notebook source
import sys
from pathlib import Path

notebook_path = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

project_root = str(
    Path("/Workspace" + notebook_path).parent.parent
)

if project_root not in sys.path:
    sys.path.insert(0, project_root)

# COMMAND ----------

import importlib
import src.incremental

importlib.reload(src.incremental)

from src.incremental import demo

# COMMAND ----------

# Databricks notebook source

import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent))

from src.config import Config
from src.incremental import NAMES, audited, demo
from src.control import watermark, check_batch
from src.audit import event

# COMMAND ----------

parameters = {
    "account": "stretailplatformdev001",
    "catalog": "retail_sales_v2_dev",
    "scope": "retail-dev-secrets",
    "run_id": "manual",
    "batch_id": "1",
    "demo_mode": "false",
}

for key, default in parameters.items():
    dbutils.widgets.text(key, default)

# COMMAND ----------

cfg = Config(
    dbutils.widgets.get("account"),
    dbutils.widgets.get("catalog"),
    dbutils.widgets.get("scope"),
)

run_id = dbutils.widgets.get("run_id")
batch = int(dbutils.widgets.get("batch_id"))

demo_mode = (
    dbutils.widgets.get("demo_mode")
    .strip()
    .lower()
)

if demo_mode not in ("true", "false"):
    raise ValueError("demo_mode must be true or false")

spark.conf.set("spark.sql.session.timeZone", "UTC")

if cfg.catalog == "retail_sales_dev":
    raise ValueError(
        "Use the isolated incremental retail catalog"
    )

print(f"Catalog: {cfg.catalog}")
print(f"Run ID: {run_id}")
print(f"Batch ID: {batch}")
print(f"Demo mode: {demo_mode}")

# COMMAND ----------

with audited(spark, cfg, run_id, "01_ingestion"):

    previous = watermark(spark, cfg)

    check_batch(previous, batch)

    if demo_mode == "true":
        demo(spark, cfg, batch)

    for name in NAMES:

        source_path = cfg.path(
            "raw",
            f"incremental/{batch}/{name}",
        )

        df = spark.read.format("delta").load(source_path)

        row_count = df.count()

        event(
            spark,
            cfg,
            run_id,
            "01_ingestion",
            "INGESTED",
            dataset=name,
            count=row_count,
        )

        print(f"Dataset: {name}")
        print(f"Source path: {source_path}")
        print(f"Row count: {row_count}")

        display(df)

# COMMAND ----------

demo(spark, cfg, 1)

# COMMAND ----------

with audited(spark, cfg, run_id, "01_ingestion"):
    previous = watermark(spark, cfg)
    check_batch(previous, batch)
    if dbutils.widgets.get('demo_mode').lower() == 'true':
        demo(spark, cfg, batch)
    for name in NAMES:
        spark.read.format('delta').load(cfg.path('raw', f'incremental/{batch}/{name}')).count()

# COMMAND ----------

for name in ("customers", "products", "sales"):

    path = cfg.path("raw", f"incremental/2/{name}")

    df = spark.read.format("delta").load(path)

    print(f"Dataset: {name}")
    print(f"Source records: {df.count()}")

    display(df)

# COMMAND ----------

from src.incremental import audited

test_run_id = "controlled_failure_test"

try:
    with audited(spark, cfg, test_run_id, "01_ingestion"):
        spark.read.format("delta").load(
            cfg.path("raw", "failure_test/nonexistent_dataset")
        ).count()

except Exception as exc:
    print(f"Expected failure: {type(exc).__name__}")
    print("Controlled failure test completed")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     run_id,
# MAGIC     stage,
# MAGIC     status,
# MAGIC     error_type,
# MAGIC     error_code,
# MAGIC     error_message,
# MAGIC     event_time
# MAGIC FROM retail_sales_v2_dev.metadata.audit_table
# MAGIC WHERE run_id = 'controlled_failure_test'
# MAGIC ORDER BY event_time;