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
print(f"Project root: {project_root}")
print(f"Source directory exists: {Path(project_root, 'src').is_dir()}")

from src.incremental import demo

print("Module import successful")

# COMMAND ----------

import sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd().parent))
from src.config import Config
from src.incremental import audited, reports, table
from src.control import commit
from src.sample import SCHEMAS
from src.quality import reconcile
from pyspark.sql import functions as F

for key, default in [('account','stretailplatformdev001'),('catalog','retail_sales_v2_dev'),('scope','retail-dev-secrets'),('run_id','manual'),('batch_id','1'),('demo_mode','false')]:
    dbutils.widgets.text(key, default)
cfg = Config(dbutils.widgets.get('account'), dbutils.widgets.get('catalog'), dbutils.widgets.get('scope'))
run_id = dbutils.widgets.get('run_id')
batch = int(dbutils.widgets.get('batch_id'))
spark.conf.set('spark.sql.session.timeZone', 'UTC')
if cfg.catalog == 'retail_sales_dev':
    raise ValueError('Use the isolated incremental retail catalog')

# COMMAND ----------

with audited(spark, cfg, run_id, "04_validation"):
    outputs, pending = reports(spark, cfg)
    reconcile(pending, spark.table(table(cfg, 'quarantine', 'pending_sales')))
    sales = spark.table(cfg.table('sales'))
    summary = outputs['sales_summary']
    if summary.groupBy('SaleID').count().filter('count != 1').limit(1).count():
        raise ValueError('Duplicate fact in summary')
    reconcile(sales.select('SaleID'), summary.select('SaleID').unionByName(pending.select('SaleID')))
    for name in ('customers', 'products'):
        key = SCHEMAS[name].fieldNames()[0]
        hist = spark.table(cfg.table(name + '_history'))
        if hist.groupBy(key).agg(F.sum(F.col('IsCurrent').cast('int')).alias('n')).filter('n != 1').limit(1).count():
            raise ValueError('Invalid current history')
        from pyspark.sql import Window
        window = Window.partitionBy(key).orderBy('EffectiveFrom')
        checked = hist.withColumn('_next', F.lead('EffectiveFrom').over(window))
        if checked.filter(~F.col('EffectiveTo').eqNullSafe(F.col('_next')) | (F.col('EffectiveTo') <= F.col('EffectiveFrom'))).limit(1).count():
            raise ValueError('Invalid dimension effective intervals')
        reconcile(spark.table(cfg.table(name)).select(*SCHEMAS[name].fieldNames()), hist.filter('IsCurrent').select(*SCHEMAS[name].fieldNames()))
    for name, df in outputs.items():
        for fmt in ('parquet', 'delta'):
            reconcile(df, spark.read.format(fmt).load(cfg.path('processed', f'incremental/{name}/{fmt}')))
commit(spark, cfg, batch, run_id)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_catalog,
# MAGIC     table_schema,
# MAGIC     table_name,
# MAGIC     table_type
# MAGIC FROM retail_sales_v2_dev.information_schema.tables
# MAGIC WHERE table_schema <> 'information_schema'
# MAGIC ORDER BY table_schema, table_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.metadata.audit_table;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.metadata.incremental_state;

# COMMAND ----------

results = []

for name in ("customers", "products", "sales"):

    source = spark.read.format("delta").load(
        cfg.path("raw", f"incremental/1/{name}")
    )

    target = spark.table(cfg.table(name))

    source_count = source.count()
    target_count = target.count()

    results.append((
        name,
        source_count,
        target_count,
        source_count - target_count,
        "PASSED" if source_count == target_count else "FAILED"
    ))

display(spark.createDataFrame(
    results,
    ["Dataset", "Source_Count", "Target_Count", "Difference", "Status"]
))

# COMMAND ----------

from pyspark.sql import functions as F

sales = spark.table(cfg.table("sales"))
customers = spark.table(cfg.table("customers"))
products = spark.table(cfg.table("products"))

invalid_customers = sales.join(
    customers.select("CustomerID"),
    "CustomerID",
    "left_anti"
).count()

invalid_products = sales.join(
    products.select("ProductID"),
    "ProductID",
    "left_anti"
).count()

duplicate_sales = (
    sales.groupBy("SaleID")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

results = [
    ("Customer Referential Integrity", invalid_customers),
    ("Product Referential Integrity", invalid_products),
    ("Sales Duplicate Validation", duplicate_sales)
]

display(spark.createDataFrame(
    [
        (name, count, "PASSED" if count == 0 else "FAILED")
        for name, count in results
    ],
    ["Validation", "Violation_Count", "Status"]
))

assert all(count == 0 for _, count in results)

print("Data integrity validation: PASSED")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.metadata.incremental_state
# MAGIC ORDER BY batch_id DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.metadata.audit_table
# MAGIC WHERE run_id = 'manual_batch_2';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.metadata.incremental_state
# MAGIC ORDER BY batch_id DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.metadata.incremental_state
# MAGIC ORDER BY batch_id DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN retail_sales_v2_dev.quarantine;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CustomerID,
# MAGIC     CustomerName,
# MAGIC     Email,
# MAGIC     City,
# MAGIC     UpdatedAt,
# MAGIC     BatchID
# MAGIC FROM retail_sales_v2_dev.quarantine.customers_invalid_4;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.metadata.incremental_state;