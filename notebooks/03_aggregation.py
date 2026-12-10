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
from src.incremental import audited, reports, replace, table

for key, default in [('account','stretailplatformdev001'),('catalog','retail_sales_v2_dev'),('scope','retail-dev-secrets'),('run_id','manual'),('batch_id','1'),('demo_mode','false')]:
    dbutils.widgets.text(key, default)
cfg = Config(dbutils.widgets.get('account'), dbutils.widgets.get('catalog'), dbutils.widgets.get('scope'))
run_id = dbutils.widgets.get('run_id')
batch = int(dbutils.widgets.get('batch_id'))
spark.conf.set('spark.sql.session.timeZone', 'UTC')
if cfg.catalog == 'retail_sales_dev':
    raise ValueError('Use the isolated incremental retail catalog')

# COMMAND ----------

with audited(spark, cfg, run_id, "03_aggregation"):
    outputs, pending = reports(spark, cfg)
    replace(pending, table(cfg, 'quarantine', 'pending_sales'))
    for name, df in outputs.items():
        for fmt in ('parquet', 'delta'):
            df.write.format(fmt).mode('overwrite').save(cfg.path('processed', f'incremental/{name}/{fmt}'))

# COMMAND ----------

from src.incremental import reports

report_dfs, pending = reports(spark, cfg)

for name, df in report_dfs.items():
    print(f"Report: {name}")
    display(df)

# COMMAND ----------

pending_count = pending.count()

print(f"Pending sales records: {pending_count}")

display(pending)

assert pending_count == 0, "Unresolved sales records found"

print("Pending sales validation: PASSED")