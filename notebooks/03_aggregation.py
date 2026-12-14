# Databricks notebook source
import sys
from pathlib import Path
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, str(Path("/Workspace" + notebook_path).parent.parent))
from src.config import Config
from src.incremental import audited, reports, replace, table

for key, default in [('account','stretailplatformdev001'),('catalog','retail_sales_v2_dev'),('scope','retail-dev-secrets'),('run_id','manual')]:
    dbutils.widgets.text(key, default)
cfg = Config(dbutils.widgets.get('account'), dbutils.widgets.get('catalog'), dbutils.widgets.get('scope'))
run_id = dbutils.widgets.get('run_id')
spark.conf.set('spark.sql.session.timeZone', 'UTC')

if cfg.catalog == 'retail_sales_dev':
    raise ValueError('Use the isolated incremental retail catalog')

spark.sql(f"USE CATALOG `{cfg.catalog}`")

# COMMAND ----------

with audited(spark, cfg, run_id, "03_aggregation"):
    outputs, pending = reports(spark, cfg)
    replace(pending, table(cfg, 'quarantine', 'pending_sales'))
    for name, df in outputs.items():
        target_table = f'{cfg.catalog}.aggregated.{name}'

        df.write.format('delta').mode('overwrite').saveAsTable(
            target_table
        )

        df.write.format('parquet').mode('overwrite').save(
            cfg.path('processed', f'incremental/{name}/parquet')
        )