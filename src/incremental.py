"""Append-only change feed; single writer, closed contiguous batch IDs."""
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from src.sample import SCHEMAS, generate
from src.quality import reconcile
from src.audit import event, log_failure, get_error_details
from src.scd import current, history, synchronize
from contextlib import contextmanager

NAMES = ('customers', 'products', 'sales')


def table(cfg, schema, name):
    return f'{cfg.catalog}.{schema}.{name}'


def merge_events(spark, df, target, keys):
    if not spark.catalog.tableExists(target):
        df.write.format('delta').mode('append').saveAsTable(target)
        return
    condition = ' AND '.join(f't.`{k}` = s.`{k}`' for k in keys)
    (DeltaTable.forName(spark, target).alias('t').merge(df.alias('s'), condition)
     .whenNotMatchedInsertAll().execute())


def replace(df, target):
    df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').saveAsTable(target)


def demo(spark, cfg, batch):
    """Generate deterministic source data for development testing."""

    if batch not in (1, 2, 3):
        raise ValueError("Supported synthetic batches: 1, 2 and 3")

    effective_dates = {
        1: "2026-01-01",
        2: "2026-03-01",
        3: "2026-02-01",
    }

    for name, df in generate(spark).items():

        key = SCHEMAS[name].fields[0].name

        if batch != 1:
            df = df.filter(F.col(key) == 1)

            if name == "customers":
                df = df.withColumn(
                    "City",
                    F.lit("Ottawa" if batch == 2 else "Montreal"),
                )

            elif name == "products":
                df = df.withColumn(
                    "Price",
                    F.lit(12.0 if batch == 2 else 8.0),
                )

            else:
                df = df.withColumn(
                    "SaleID",
                    F.lit(40 + batch),
                )

        df = (
            df.withColumn(
                "UpdatedAt",
                F.to_timestamp(F.lit(effective_dates[batch])),
            )
            .withColumn("BatchID", F.lit(batch).cast("long"))
        )

        path = cfg.path(
            "raw",
            f"incremental/{batch}/{name}",
        )

        if DeltaTable.isDeltaTable(spark, path):

            existing = spark.read.format("delta").load(path)

            reconcile(df, existing)

            print(f"Existing source batch verified: {name}")

        else:

            (
                df.write
                .format("delta")
                .mode("append")
                .save(path)
            )

            print(f"Source batch created: {name}")

        print(f"Source path: {path}")


def prepare(name, raw):
    """Validate payload per event, retaining distinct historical changes."""
    cols = SCHEMAS[name].fieldNames()
    key = cols[0]
    typed = raw.select(*[F.expr(f'try_cast(`{f.name}` as {f.dataType.simpleString()})').alias(f.name) for f in SCHEMAS[name]],
                       F.expr('try_cast(UpdatedAt as timestamp)').alias('UpdatedAt'), F.col('BatchID').cast('long').alias('BatchID'))
    for f in SCHEMAS[name]:
        if f.dataType.simpleString() == 'string':
            typed = typed.withColumn(f.name, F.trim(F.col(f.name)))
    typed = typed.dropDuplicates()
    # Validate individual payloads without rejecting legitimate historical versions.
    valid = F.col(key) > 0
    for c in cols + ['UpdatedAt', 'BatchID']:
        valid = valid & F.col(c).isNotNull()
    for f in SCHEMAS[name]:
        if f.dataType.simpleString() == 'string':
            valid = valid & (F.length(f.name) > 0)
    if name == 'customers':
        valid = valid & F.col('Email').rlike(r'^[^@ ]+@[^@ ]+\.[^@ ]+$')
    elif name == 'products':
        valid = valid & (F.col('Price') > 0) & (F.col('Price') < float('inf')) & ~F.isnan('Price')
    else:
        valid = valid & (F.col('Quantity') > 0) & (F.col('CustomerID') > 0) & (F.col('ProductID') > 0)
    valid = F.coalesce(valid, F.lit(False))
    return typed.filter(valid), typed.filter(~valid)


def resolve(events, key, cols):
    """Quarantine ambiguous business key/time pairs, including cross-batch conflicts."""
    payload = events.select(*cols, 'UpdatedAt').distinct()
    conflicts = payload.groupBy(key, 'UpdatedAt').count().filter('count > 1').select(key, 'UpdatedAt')
    return payload.join(conflicts, [key, 'UpdatedAt'], 'left_anti'), payload.join(conflicts, [key, 'UpdatedAt'], 'left_semi')


def process(spark, cfg, batch):
    for name in NAMES:
        cols = SCHEMAS[name].fieldNames(); key = cols[0]
        raw = spark.read.format('delta').load(cfg.path('raw', f'incremental/{batch}/{name}'))
        if raw.filter(F.col('BatchID').isNull() | (F.col('BatchID') != batch)).limit(1).count():
            raise ValueError('Incorrect batch ID')
        good, bad = prepare(name, raw)
        ledger = table(cfg, 'raw', name + '_events')
        good = good.withColumn('EventID', F.sha2(F.to_json(F.struct(*cols, 'UpdatedAt')), 256)).dropDuplicates(['EventID'])
        merge_events(spark, good, ledger, ['EventID'])
        replace(bad, table(cfg, 'quarantine', f'{name}_invalid_{batch}'))
        affected = good.select(key).distinct()
        resolved, conflicts = resolve(spark.table(ledger).join(affected, key, 'left_semi'), key, cols)
        synchronize(spark, conflicts, table(cfg, 'quarantine', name + '_conflicts'), affected, key, cols + ['UpdatedAt'])
        synchronize(spark, current(resolved, key), cfg.table(name), affected, key, [key])
        if name != 'sales':
            synchronize(spark, history(resolved, key, cols), cfg.table(name + '_history'), affected, key, ['DimensionKey'])


def reports(spark, cfg):
    from src.scd import historical_summary
    sales = spark.table(cfg.table('sales')).drop('UpdatedAt')
    summary = historical_summary(sales, spark.table(cfg.table('customers_history')), spark.table(cfg.table('products_history')))
    pending = sales.join(summary.select('SaleID'), 'SaleID', 'left_anti')
    top_c = summary.groupBy('CustomerID', 'CustomerName').agg(F.sum('TotalAmount').alias('Revenue')).orderBy(F.desc('Revenue'), 'CustomerID').limit(3)
    top_p = summary.groupBy('ProductID', 'ProductName').agg(F.sum('Quantity').alias('UnitsSold'), F.sum('TotalAmount').alias('Revenue'))
    return {'sales_summary': summary, 'top_customers': top_c, 'top_products': top_p}, pending


@contextmanager
def audited(spark, cfg, run_id, stage):
    try:
        event(spark, cfg, run_id, stage, 'STARTED')
        yield
        event(spark, cfg, run_id, stage, 'SUCCEEDED')
    except Exception as exc:
        log_failure(spark, cfg, run_id, stage, exc)
        raise
