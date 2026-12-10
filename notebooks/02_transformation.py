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

import sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd().parent))
from src.config import Config
from src.incremental import audited, process

for key, default in [('account','stretailplatformdev001'),('catalog','retail_sales_v2_dev'),('scope','retail-dev-secrets'),('run_id','manual'),('batch_id','1'),('demo_mode','false')]:
    dbutils.widgets.text(key, default)
cfg = Config(dbutils.widgets.get('account'), dbutils.widgets.get('catalog'), dbutils.widgets.get('scope'))
run_id = dbutils.widgets.get('run_id')
batch = int(dbutils.widgets.get('batch_id'))
spark.conf.set('spark.sql.session.timeZone', 'UTC')
if cfg.catalog == 'retail_sales_dev':
    raise ValueError('Use the isolated incremental retail catalog')

# COMMAND ----------

with audited(spark, cfg, run_id, "02_transformation"):
    process(spark, cfg, batch)

# COMMAND ----------

for name in ("customers", "products", "sales"):
    print(f"Table: {cfg.table(name)}")
    display(spark.table(cfg.table(name)))

# COMMAND ----------

from pyspark.sql import functions as F

for name, key in [
    ("customers", "CustomerID"),
    ("products", "ProductID")
]:
    df = spark.table(cfg.table(name))

    duplicates = (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"Table: {name}")
    print(f"Total records: {df.count()}")
    print(f"Unique business keys: {df.select(key).distinct().count()}")
    print(f"Duplicate business keys: {duplicates}")

    assert duplicates == 0, f"Duplicate keys found in {name}"

    display(df.orderBy(key))

# COMMAND ----------

for name, key in [
    ("customers_history", "CustomerID"),
    ("products_history", "ProductID")
]:
    df = spark.table(cfg.table(name))

    print(f"Table: {name}")
    print(f"Total historical records: {df.count()}")
    print(f"Unique business keys: {df.select(key).distinct().count()}")

    display(df.orderBy(key))

# COMMAND ----------

for name in ("customers", "products", "sales"):

    table_name = f"{cfg.catalog}.raw.{name}_events"
    df = spark.table(table_name)

    total = df.count()
    unique = df.select("EventID").distinct().count()

    print(f"Table: {table_name}")
    print(f"Total events: {total}")
    print(f"Unique events: {unique}")
    print(f"Duplicate events: {total - unique}")

    assert total == unique, f"Duplicate events found in {name}"

    display(df)

# COMMAND ----------

for name in ("customers", "products", "sales"):

    table_name = f"{cfg.catalog}.quarantine.{name}_invalid_1"

    df = spark.table(table_name)

    rejected_count = df.count()

    print(f"Dataset: {name}")
    print(f"Rejected records: {rejected_count}")

    display(df)

# COMMAND ----------

customers = spark.table(cfg.table("customers"))
products = spark.table(cfg.table("products"))

print("SCD Type 1 - Updated Customer")
display(customers.filter("CustomerID = 1"))

print("SCD Type 1 - Updated Product")
display(products.filter("ProductID = 1"))

# COMMAND ----------

print("SCD Type 2 - Customer History")

display(
    spark.table(cfg.table("customers_history"))
    .filter("CustomerID = 1")
    .orderBy("EffectiveTo")
)

print("SCD Type 2 - Product History")

display(
    spark.table(cfg.table("products_history"))
    .filter("ProductID = 1")
    .orderBy("EffectiveTo")
)

# COMMAND ----------

tables = [
    "customers",
    "products",
    "sales",
    "customers_history",
    "products_history"
]

before = {
    name: spark.table(cfg.table(name)).count()
    for name in tables
}

print("Before reprocessing:", before)

# COMMAND ----------

# MAGIC %md
# MAGIC from src.incremental import process
# MAGIC
# MAGIC process(spark, cfg, 2)

# COMMAND ----------

# MAGIC %md
# MAGIC after = {
# MAGIC     name: spark.table(cfg.table(name)).count()
# MAGIC     for name in tables
# MAGIC }
# MAGIC
# MAGIC results = [
# MAGIC     (
# MAGIC         name,
# MAGIC         before[name],
# MAGIC         after[name],
# MAGIC         after[name] - before[name],
# MAGIC         "PASSED" if before[name] == after[name] else "FAILED"
# MAGIC     )
# MAGIC     for name in tables
# MAGIC ]
# MAGIC
# MAGIC display(spark.createDataFrame(
# MAGIC     results,
# MAGIC     ["Table", "Before", "After", "Difference", "Status"]
# MAGIC ))
# MAGIC
# MAGIC assert before == after, "Idempotency validation failed"
# MAGIC
# MAGIC print("Idempotency count validation: PASSED")

# COMMAND ----------

print("Late-Arriving Customer History")

display(
    spark.table(cfg.table("customers_history"))
    .filter("CustomerID = 1")
    .orderBy("EffectiveTo")
)

print("Late-Arriving Product History")

display(
    spark.table(cfg.table("products_history"))
    .filter("ProductID = 1")
    .orderBy("EffectiveTo")
)

# COMMAND ----------

display(
    spark.table(cfg.table("customers_history"))
    .filter("CustomerID = 1")
    .select(
        "CustomerID",
        "City",
        "EffectiveFrom",
        "EffectiveTo",
        "IsCurrent"
    )
    .orderBy("EffectiveFrom")
)

# COMMAND ----------

from src.incremental import prepare

raw = spark.read.format("delta").load(
    cfg.path("raw", "incremental/3/customers")
)

duplicate_input = raw.unionByName(raw)

good, bad = prepare("customers", duplicate_input)

input_count = duplicate_input.count()
valid_count = good.count()
invalid_count = bad.count()

print(f"Input records: {input_count}")
print(f"Records after deduplication: {valid_count}")
print(f"Duplicates removed: {input_count - valid_count - invalid_count}")
print(f"Invalid records: {invalid_count}")

assert input_count == 2
assert valid_count == 1
assert invalid_count == 0

print("Deduplication validation: PASSED")

# COMMAND ----------

from pyspark.sql import functions as F
from src.incremental import prepare

raw = spark.read.format("delta").load(
    cfg.path("raw", "incremental/3/customers")
)

null_record = raw.withColumn("City", F.lit(None).cast("string"))

invalid_email = raw.withColumn("Email", F.lit("invalid-email"))

invalid_id = raw.withColumn("CustomerID", F.lit(-1))

test_input = (
    raw.unionByName(null_record)
    .unionByName(invalid_email)
    .unionByName(invalid_id)
)

good, bad = prepare("customers", test_input)

print(f"Total input records: {test_input.count()}")
print(f"Valid records: {good.count()}")
print(f"Rejected records: {bad.count()}")

display(bad)

assert good.count() == 1
assert bad.count() == 3

print("Data quality validation: PASSED")