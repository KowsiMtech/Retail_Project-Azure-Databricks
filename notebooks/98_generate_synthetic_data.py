# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic Retail Data Publisher
# MAGIC
# MAGIC Generates configurable synthetic retail datasets for
# MAGIC incremental pipeline testing and validation.
# MAGIC
# MAGIC - Manual execution only
# MAGIC - Explicit DEV or PROD environment selection
# MAGIC - Configurable record counts and random seed
# MAGIC - Automatic or manual ID allocation
# MAGIC - Automatic or manual publishing identifier
# MAGIC - Existing data collision protection
# MAGIC - Explicit publishing confirmation
# MAGIC - Auto Loader-compatible JSON output

# COMMAND ----------

# MAGIC %pip install "faker>=30,<40"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import sys
import re
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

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
from src.generator import generate_retail_data
from src.autoloader import source_schema

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# Environment configuration.
dbutils.widgets.dropdown(
    "environment",
    "dev",
    ["dev", "prod"],
)

environment = dbutils.widgets.get("environment")

environment_configs = {
    "dev": Config(
        "stretailplatformdev001",
        "retail_sales_v2_dev",
        "retail-dev-secrets",
    ),
    "prod": Config(
        "stretailplatformprod001",
        "retail_sales_v2_prod",
        "retail-prod-secrets",
    ),
}

if environment not in environment_configs:
    raise ValueError("Unsupported environment")

cfg = environment_configs[environment]

spark.sql(f"USE CATALOG `{cfg.catalog}`")

print(f"Environment: {environment.upper()}")
print(f"Catalog: {cfg.catalog}")
print(f"Storage account: {cfg.account}")

# COMMAND ----------

# Synthetic data generation parameters.
# Use "auto" for automatic ID allocation.

parameters = {
    "customer_count": "10",
    "product_count": "5",
    "sales_count": "100",
    "seed": "42",
    "customer_start_id": "auto",
    "product_start_id": "auto",
    "sale_start_id": "auto",
    "reference_date": date.today().isoformat(),
    "publish_id": "auto",
}

for key, default in parameters.items():
    dbutils.widgets.text(key, default)

dbutils.widgets.dropdown(
    "confirm_publish",
    "false",
    ["false", "true"],
)

# COMMAND ----------

generation_config = {
    "customer_count": int(
        dbutils.widgets.get("customer_count")
    ),
    "product_count": int(
        dbutils.widgets.get("product_count")
    ),
    "sales_count": int(
        dbutils.widgets.get("sales_count")
    ),
    "seed": int(dbutils.widgets.get("seed")),
    "reference_date": date.fromisoformat(
        dbutils.widgets.get("reference_date")
    ),
}

publish_id = dbutils.widgets.get("publish_id").strip()

if publish_id == "auto":
    publish_id = (
        f"synthetic_"
        f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}_"
        f"{uuid4().hex[:8]}"
    )

confirm_publish = (
    dbutils.widgets.get("confirm_publish") == "true"
)

# COMMAND ----------

# Restrict publishing to approved Retail V2 environments.
if cfg.catalog not in (
    "retail_sales_v2_dev",
    "retail_sales_v2_prod",
):
    raise ValueError(
        "Synthetic publishing is allowed only in Retail V2"
    )

# Validate publishing identifier.
if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", publish_id):
    raise ValueError(
        "Publish ID must contain only letters, numbers, "
        "underscores or hyphens"
    )

# COMMAND ----------

def list_directory(path):
    """Handle missing directories during the initial load."""

    try:
        return dbutils.fs.ls(path)

    except Exception as exc:
        if any(error in str(exc) for error in (
            "FileNotFoundException",
            "PATH_NOT_FOUND",
            "PathNotFound",
        )):
            return []

        # Permission and connectivity errors must fail.
        raise


def existing_tables(name):
    """Return candidate tables containing retail records."""

    return [
        f"{cfg.catalog}.raw.{name}_bronze",
        f"{cfg.catalog}.raw.{name}_events",
        f"{cfg.catalog}.processed.{name}",
        f"{cfg.catalog}.sales_reporting.{name}",
    ]


def read_landing_data(name):
    """Read existing landing files, if available."""

    landing_path = cfg.path("raw", f"landing/{name}")

    if not list_directory(landing_path):
        return None

    return (
        spark.read
        .schema(source_schema(name))
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.json")
        .json(landing_path)
    )


def next_start_id(name, key):
    """Allocate IDs above existing tables and landing files."""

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

    return max_id + 1

# COMMAND ----------

# Resolve automatic or manual starting IDs.

entities = {
    "customers": ("CustomerID", "customer_start_id"),
    "products": ("ProductID", "product_start_id"),
    "sales": ("SaleID", "sale_start_id"),
}

for name, (key, parameter) in entities.items():
    value = dbutils.widgets.get(parameter).strip()

    generation_config[parameter] = (
        next_start_id(name, key)
        if value == "auto"
        else int(value)
    )

# COMMAND ----------

# Validate record counts and ID ranges.

max_integer_id = 2_147_483_647

id_ranges = {
    "customers": (
        "CustomerID",
        generation_config["customer_start_id"],
        generation_config["customer_count"],
    ),
    "products": (
        "ProductID",
        generation_config["product_start_id"],
        generation_config["product_count"],
    ),
    "sales": (
        "SaleID",
        generation_config["sale_start_id"],
        generation_config["sales_count"],
    ),
}

print(f"Environment: {environment.upper()}")
print(f"Catalog: {cfg.catalog}")
print(f"Publish ID: {publish_id}")

for name, (key, start_id, count) in id_ranges.items():
    if start_id <= 0 or count <= 0:
        raise ValueError(
            f"{name}: starting ID and count must be positive"
        )

    end_id = start_id + count - 1

    if end_id > max_integer_id:
        raise ValueError(
            f"{name}: generated IDs exceed IntegerType limits"
        )

    print(
        f"{name}: {count:,} records | "
        f"{key}: {start_id:,} - {end_id:,}"
    )

# COMMAND ----------

# Resolve unique publishing destinations.

publish_paths = {
    name: cfg.path(
        "raw",
        f"landing/{name}/{publish_id}",
    )
    for name in id_ranges
}

for name, path in publish_paths.items():
    print(f"{name}: {path}")

# COMMAND ----------

# Require explicit confirmation before publishing.

if not confirm_publish:
    dbutils.notebook.exit(
        "Preview completed. No data published. "
        "Set confirm_publish=true and rerun the notebook."
    )

# COMMAND ----------

def validate_id_collisions():
    """Reject generated IDs that overlap existing retail data."""

    for name, (key, start_id, count) in id_ranges.items():
        end_id = start_id + count - 1

        # Check existing Delta tables.
        for table_name in existing_tables(name):
            if spark.catalog.tableExists(table_name):
                collision = (
                    spark.table(table_name)
                    .filter(F.col(key).between(start_id, end_id))
                    .limit(1)
                    .count()
                )

                if collision:
                    raise ValueError(
                        f"ID collision detected in {table_name}. "
                        f"Choose a different starting ID for {name}."
                    )

        # Check landing files, including data not yet ingested.
        existing_files = read_landing_data(name)

        if existing_files is not None:
            collision = (
                existing_files
                .filter(F.col(key).between(start_id, end_id))
                .limit(1)
                .count()
            )

            if collision:
                raise ValueError(
                    f"ID collision detected in {name} landing files. "
                    f"Choose a different starting ID for {name}."
                )

        print(f"{name}: ID collision validation passed")


validate_id_collisions()

# COMMAND ----------

# Check all destinations before writing any dataset.

for name, path in publish_paths.items():
    landing_path = cfg.path("raw", f"landing/{name}")

    existing_entries = {
        entry.name.rstrip("/")
        for entry in list_directory(landing_path)
    }

    if publish_id in existing_entries:
        raise ValueError(
            f"Publishing destination already exists: {path}. "
            "Use a new publish ID."
        )

# COMMAND ----------

# Generate synthetic retail datasets.

datasets = generate_retail_data(
    spark,
    **generation_config,
)

# COMMAND ----------

# Validate generated record counts before publishing.

record_counts = {}

for name, df in datasets.items():
    actual_count = df.count()
    expected_count = id_ranges[name][2]

    if actual_count != expected_count:
        raise ValueError(
            f"{name}: expected {expected_count} records, "
            f"generated {actual_count}"
        )

    record_counts[name] = actual_count

# COMMAND ----------

# Publish JSON files to Auto Loader landing directories.

for name, df in datasets.items():
    destination = publish_paths[name]

    (
        df.write
        .mode("errorifexists")
        .option("ignoreNullFields", "false")
        .json(destination)
    )

    print(
        f"Published {record_counts[name]:,} "
        f"{name} records to {destination}"
    )

# COMMAND ----------

# Publishing summary.

print("=" * 60)
print("SYNTHETIC DATA PUBLISHING COMPLETED")
print("=" * 60)

print(f"Environment: {environment.upper()}")
print(f"Catalog    : {cfg.catalog}")
print(f"Publish ID : {publish_id}")
print(f"Seed       : {generation_config['seed']}")

for name, count in record_counts.items():
    print(f"{name.capitalize():12}: {count:,}")

print(f"Total       : {sum(record_counts.values()):,}")
print("=" * 60)

print("Data is ready for the next Auto Loader pipeline run.")