# Databricks notebook source
import sys
from pathlib import Path
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, str(Path("/Workspace" + notebook_path).parent.parent))
from src.config import Config
from src.incremental import audited, reports, table
from src.sample import SCHEMAS
from src.quality import reconcile
from pyspark.sql import functions as F

for key, default in [('account','stretailplatformdev001'),('catalog','retail_sales_v2_dev'),('scope','retail-dev-secrets'),('run_id','manual')]:
    dbutils.widgets.text(key, default)
cfg = Config(dbutils.widgets.get('account'), dbutils.widgets.get('catalog'), dbutils.widgets.get('scope'))
run_id = dbutils.widgets.get('run_id')
spark.conf.set('spark.sql.session.timeZone', 'UTC')

if cfg.catalog == 'retail_sales_dev':
    raise ValueError('Use the isolated incremental retail catalog')

spark.sql(f"USE CATALOG `{cfg.catalog}`")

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
