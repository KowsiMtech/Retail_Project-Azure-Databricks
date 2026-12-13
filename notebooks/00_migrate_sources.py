# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM retail_sales_v2_dev.metadata.incremental_state
# MAGIC ORDER BY batch_id;

# COMMAND ----------

display(dbutils.fs.ls(cfg.path("raw", "incremental")))

# COMMAND ----------

# One-time export of existing immutable Delta source batches into JSON landing.

import sys
from pathlib import Path

notebook_path = (
    dbutils.notebook.entry_point.getDbutils()
    .notebook().getContext().notebookPath().get()
)

sys.path.insert(
    0, str(Path('/Workspace' + notebook_path).parent.parent)
)

from src.config import Config
from src.incremental import NAMES
from src.quality import reconcile
from src.autoloader import source_schema

cfg = Config(
    'stretailplatformdev001',
    'retail_sales_v2_dev',
    'retail-dev-secrets'
)

spark.conf.set('spark.sql.session.timeZone', 'UTC')

# Verified legacy source batches for one-time migration
batches = [1, 2, 3, 4, 5]

for name in NAMES:
    for batch in batches:
        source = spark.read.format('delta').load(
            cfg.path('raw', f'incremental/{batch}/{name}')
        )

        path = cfg.path('raw', f'landing/{name}/legacy_{batch}')
        parent = cfg.path('raw', f'landing/{name}')

        dbutils.fs.mkdirs(parent)

        if any(
            x.name.rstrip('/') == f'legacy_{batch}'
            for x in dbutils.fs.ls(parent)
        ):
            reconcile(
                source.select(*source_schema(name).fieldNames()),
                spark.read.schema(source_schema(name)).json(path)
            )

            print(f"VERIFIED: {name} | Legacy batch {batch}")

        else:
            source.write.mode('append').json(path)

            print(f"MIGRATED: {name} | Legacy batch {batch}")

print("Legacy source migration completed successfully.")

# COMMAND ----------

for name in NAMES:
    print(f"Dataset: {name}")
    display(dbutils.fs.ls(cfg.path("raw", f"landing/{name}")))