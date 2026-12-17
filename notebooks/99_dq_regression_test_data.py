# Databricks notebook source
# MAGIC %md
# MAGIC # Metadata-Driven DQ Regression Test Data Publisher
# MAGIC
# MAGIC DEV-only controlled test data for validating:
# MAGIC
# MAGIC - Metadata-driven validation rules
# MAGIC - Valid and invalid record processing
# MAGIC - Duplicate handling
# MAGIC - Auto Loader rescued data
# MAGIC - SCD Type 2 history
# MAGIC - Incremental pipeline processing
# MAGIC
# MAGIC Manual execution only. Never publish to PROD.

# COMMAND ----------

import sys
import re

from datetime import datetime, timezone, timedelta
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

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

from src.config import Config
from src.autoloader import source_schema

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# DEV-only configuration.

cfg = Config(
    "stretailplatformdev001",
    "retail_sales_v2_dev",
    "retail-dev-secrets",
)

if (
    cfg.catalog != "retail_sales_v2_dev"
    or cfg.account != "stretailplatformdev001"
):
    raise RuntimeError(
        "DQ regression publishing is restricted to DEV."
    )

spark.sql(f"USE CATALOG `{cfg.catalog}`")

print(f"Catalog: {cfg.catalog}")
print(f"Storage account: {cfg.account}")

# COMMAND ----------

# Explicit publishing controls.

dbutils.widgets.text(
    "publish_id",
    "dq_regression_001",
)

dbutils.widgets.dropdown(
    "confirm_publish",
    "false",
    ["false", "true"],
)

publish_id = dbutils.widgets.get("publish_id").strip()

confirm_publish = (
    dbutils.widgets.get("confirm_publish") == "true"
)

if not re.fullmatch(
    r"dq_regression_[A-Za-z0-9_-]{1,60}",
    publish_id,
):
    raise ValueError("Invalid regression publish ID.")

# COMMAND ----------

def list_directory(path):
    try:
        return dbutils.fs.ls(path)

    except Exception as exc:
        if any(
            error in str(exc)
            for error in (
                "FileNotFoundException",
                "PATH_NOT_FOUND",
                "PathNotFound",
            )
        ):
            return []

        raise


def existing_tables(name):
    return [
        f"{cfg.catalog}.raw.{name}_bronze",
        f"{cfg.catalog}.raw.{name}_events",
        f"{cfg.catalog}.processed.{name}",
        f"{cfg.catalog}.sales_reporting.{name}",
    ]


def read_landing_data(name):
    path = cfg.path("raw", f"landing/{name}")

    if not list_directory(path):
        return None

    return (
        spark.read
        .schema(source_schema(name))
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.json")
        .json(path)
    )


def next_start_id(name, key, required_ids):
    max_id = 9999

    for table_name in existing_tables(name):
        if spark.catalog.tableExists(table_name):
            value = (
                spark.table(table_name)
                .agg(F.max(key))
                .first()[0]
            )

            max_id = max(max_id, value or 0)

    landing_df = read_landing_data(name)

    if landing_df is not None:
        value = (
            landing_df
            .agg(F.max(key))
            .first()[0]
        )

        max_id = max(max_id, value or 0)

    start_id = max_id + 1

    if start_id + required_ids - 1 > 2_147_483_647:
        raise ValueError(
            f"{name}: ID allocation exceeds IntegerType."
        )

    return start_id

# COMMAND ----------

# Resolve unique destinations before preparing data.

names = ("customers", "products", "sales")

publish_paths = {
    name: cfg.path(
        "raw",
        f"landing/{name}/{publish_id}",
    )
    for name in names
}

for name in names:
    landing_path = cfg.path("raw", f"landing/{name}")

    existing_entries = {
        entry.name.rstrip("/")
        for entry in list_directory(landing_path)
    }

    if publish_id in existing_entries:
        raise RuntimeError(
            f"Publishing destination already exists: "
            f"{publish_paths[name]}"
        )

# COMMAND ----------

# Allocate new business identifiers.

customer_id = next_start_id(
    "customers",
    "CustomerID",
    4,
)

product_id = next_start_id(
    "products",
    "ProductID",
    4,
)

sale_id = next_start_id(
    "sales",
    "SaleID",
    4,
)

event_time = datetime.now(timezone.utc).replace(
    microsecond=0
)

previous_time = event_time - timedelta(days=1)

business_date = previous_time.date()

registration_date = (
    business_date - timedelta(days=30)
)

# COMMAND ----------

# Customer regression scenarios.

customer_valid = (
    customer_id,
    "DQ Test Customer",
    "Calgary",
    f"dq{customer_id}@example.com",
    registration_date,
    previous_time,
    None,
)

customer_updated = (
    customer_id,
    "DQ Test Customer",
    "Toronto",
    f"dq{customer_id}@example.com",
    registration_date,
    event_time,
    None,
)

customer_rows = [
    # Valid initial customer.
    customer_valid,

    # Exact duplicate.
    customer_valid,

    # New version of the same customer.
    customer_updated,

    # Invalid email.
    (
        customer_id + 1,
        "Invalid Email Customer",
        "Calgary",
        "invalid-email",
        registration_date,
        event_time,
        None,
    ),

    # Empty customer name.
    (
        customer_id + 2,
        "   ",
        "Calgary",
        f"dq{customer_id + 2}@example.com",
        registration_date,
        event_time,
        None,
    ),

    # Null city.
    (
        customer_id + 3,
        "Missing City Customer",
        None,
        f"dq{customer_id + 3}@example.com",
        registration_date,
        event_time,
        None,
    ),
]

customers = spark.createDataFrame(
    customer_rows,
    schema=source_schema("customers"),
)

# COMMAND ----------

# Product regression scenarios.

product_valid = (
    product_id,
    "DQ Test Product",
    "Electronics",
    100.0,
    previous_time,
    None,
)

product_rows = [
    # Valid product.
    product_valid,

    # Exact duplicate.
    product_valid,

    # Negative price.
    (
        product_id + 1,
        "Negative Price Product",
        "Electronics",
        -25.0,
        event_time,
        None,
    ),

    # Zero price.
    (
        product_id + 2,
        "Zero Price Product",
        "Electronics",
        0.0,
        event_time,
        None,
    ),

    # Null price.
    (
        product_id + 3,
        "Missing Price Product",
        "Electronics",
        None,
        event_time,
        None,
    ),
]

products = spark.createDataFrame(
    product_rows,
    schema=source_schema("products"),
)

# COMMAND ----------

# Sales regression scenarios.

sale_valid = (
    sale_id,
    customer_id,
    product_id,
    2,
    business_date,
    event_time,
    None,
)

sales_rows = [
    # Valid sale.
    sale_valid,

    # Exact duplicate.
    sale_valid,

    # Zero quantity.
    (
        sale_id + 1,
        customer_id,
        product_id,
        0,
        business_date,
        event_time,
        None,
    ),

    # Negative quantity.
    (
        sale_id + 2,
        customer_id,
        product_id,
        -3,
        business_date,
        event_time,
        None,
    ),
]

sales = spark.createDataFrame(
    sales_rows,
    schema=source_schema("sales"),
)

# Unexpected source column for rescued-data validation.

rescued_sales = spark.createDataFrame(
    [
        (
            sale_id + 3,
            customer_id,
            product_id,
            1,
            business_date,
            event_time,
            None,
        )
    ],
    schema=source_schema("sales"),
).withColumn(
    "DQUnexpectedField",
    F.lit("schema_rescue_test").cast(StringType()),
)

# COMMAND ----------

# Prepare publishing summary.

datasets = {
    "customers": customers,
    "products": products,
    "sales": sales,
}

expected_counts = {
    "customers": 6,
    "products": 5,
    "sales": 4,
}

for name, df in datasets.items():
    actual_count = df.count()

    if actual_count != expected_counts[name]:
        raise RuntimeError(
            f"{name}: unexpected generated record count."
        )

if rescued_sales.count() != 1:
    raise RuntimeError(
        "Expected exactly one rescued-data test record."
    )

print("=" * 60)
print("DQ REGRESSION TEST DATA PREVIEW")
print("=" * 60)

print(f"Catalog: {cfg.catalog}")
print(f"Publish ID: {publish_id}")

print(f"Customer starting ID: {customer_id}")
print(f"Product starting ID: {product_id}")
print(f"Sale starting ID: {sale_id}")

print(f"Initial event time: {previous_time}")
print(f"Updated event time: {event_time}")

print("Customers: 6")
print("Products : 5")
print("Sales    : 5 (including rescued-data test)")
print("Total    : 16")

for name, path in publish_paths.items():
    print(f"{name}: {path}")

# COMMAND ----------

# Require explicit confirmation before writing.

if not confirm_publish:
    dbutils.notebook.exit(
        "Preview completed. No data published. "
        "Set confirm_publish=true and rerun the notebook."
    )

# COMMAND ----------

# Publish controlled regression records.

for name, df in datasets.items():
    destination = publish_paths[name]

    (
        df.coalesce(1)
        .write
        .mode("append")
        .option("ignoreNullFields", "false")
        .json(destination)
    )

    print(
        f"Published {expected_counts[name]} "
        f"{name} records."
    )

# Publish the unexpected-column record separately.

(
    rescued_sales.coalesce(1)
    .write
    .mode("append")
    .option("ignoreNullFields", "false")
    .json(publish_paths["sales"])
)

print("Published 1 rescued-data test record.")

print("=" * 60)
print("DQ REGRESSION DATA PUBLISHING COMPLETED")
print("=" * 60)

print(f"Catalog: {cfg.catalog}")
print(f"Publish ID: {publish_id}")
print(f"Customer starting ID: {customer_id}")
print(f"Product starting ID: {product_id}")
print(f"Sale starting ID: {sale_id}")
print("Total published records: 16")
print("Ready for the next DEV Auto Loader pipeline run.")