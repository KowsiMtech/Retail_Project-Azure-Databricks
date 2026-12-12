# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic Retail Data Publisher
# MAGIC
# MAGIC Generates configurable synthetic retail datasets for
# MAGIC incremental pipeline testing and development.
# MAGIC
# MAGIC - Manual execution only
# MAGIC - Development environment only
# MAGIC - Configurable record counts and random seed
# MAGIC - Explicit publishing confirmation
# MAGIC - Auto Loader-compatible JSON output

# COMMAND ----------

# MAGIC %pip install "faker>=30,<40"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import sys
from datetime import date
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

from src.config import Config
from src.generator import generate_retail_data

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# Environment configuration
cfg = Config(
    "stretailplatformdev001",
    "retail_sales_v2_dev",
    "retail-dev-secrets",
)

spark.sql(f"USE CATALOG `{cfg.catalog}`")

# COMMAND ----------

# Synthetic data generation parameters
parameters = {
    "customer_count": "100",
    "product_count": "50",
    "sales_count": "1000",
    "seed": "42",
    "customer_start_id": "10000",
    "product_start_id": "10000",
    "sale_start_id": "10000",
    "reference_date": "2026-01-01",
    "publish_id": "synthetic_001",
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
    "customer_count": int(dbutils.widgets.get("customer_count")),
    "product_count": int(dbutils.widgets.get("product_count")),
    "sales_count": int(dbutils.widgets.get("sales_count")),
    "seed": int(dbutils.widgets.get("seed")),
    "customer_start_id": int(
        dbutils.widgets.get("customer_start_id")
    ),
    "product_start_id": int(
        dbutils.widgets.get("product_start_id")
    ),
    "sale_start_id": int(
        dbutils.widgets.get("sale_start_id")
    ),
    "reference_date": date.fromisoformat(
        dbutils.widgets.get("reference_date")
    ),
}

publish_id = dbutils.widgets.get("publish_id").strip()

confirm_publish = (
    dbutils.widgets.get("confirm_publish") == "true"
)

# COMMAND ----------

import re

# Restrict publishing to the development environment.
if cfg.catalog != "retail_sales_v2_dev":
    raise ValueError(
        "Synthetic data publishing is allowed only in DEV"
    )

# Validate publishing identifier.
if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", publish_id):
    raise ValueError(
        "Publish ID must contain only letters, numbers, "
        "underscores or hyphens"
    )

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

# Require explicit confirmation before publishing.
if not confirm_publish:
    dbutils.notebook.exit(
        "Preview completed. Set confirm_publish=true "
        "to proceed with publishing."
    )

    # COMMAND ----------

from pyspark.sql import functions as F

from src.autoloader import source_schema


def validate_id_collisions():
    """Reject generated IDs that overlap existing retail data."""

    for name, (key, start_id, count) in id_ranges.items():
        end_id = start_id + count - 1

        existing_tables = [
            f"{cfg.catalog}.raw.{name}_bronze",
            f"{cfg.catalog}.raw.{name}_events",
            f"{cfg.catalog}.processed.{name}",
            f"{cfg.catalog}.sales_reporting.{name}",
        ]

        # Check existing Delta tables.
        for table_name in existing_tables:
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
        landing_path = cfg.path("raw", f"landing/{name}")

        existing_files = (
            spark.read
            .schema(source_schema(name))
            .option("recursiveFileLookup", "true")
            .json(landing_path)
        )

        collision = (
            existing_files
            .filter(F.col(key).between(start_id, end_id))
            .limit(1)
            .count()
        )

        if collision:
            raise ValueError(
                f"ID collision detected in {landing_path}. "
                f"Choose a different starting ID for {name}."
            )

        print(f"{name}: ID collision validation passed")


validate_id_collisions()

# COMMAND ----------

# Resolve unique publishing destinations.
publish_paths = {
    name: cfg.path(
        "raw",
        f"landing/{name}/{publish_id}",
    )
    for name in id_ranges
}

# Check all destinations before writing any dataset.
for name, path in publish_paths.items():
    landing_path = cfg.path("raw", f"landing/{name}")

    existing_entries = {
        entry.name.rstrip("/")
        for entry in dbutils.fs.ls(landing_path)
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
        .mode("append")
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

print(f"Catalog    : {cfg.catalog}")
print(f"Publish ID : {publish_id}")
print(f"Seed       : {generation_config['seed']}")

for name, count in record_counts.items():
    print(f"{name.capitalize():12}: {count:,}")

print(f"Total       : {sum(record_counts.values()):,}")
print("=" * 60)

print("Data is ready for the next Auto Loader pipeline run.")