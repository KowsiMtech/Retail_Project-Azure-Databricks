"""Effective-time dimension history and affected-key Delta synchronization."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

def current(events, key):
    w = Window.partitionBy(key).orderBy(F.col('UpdatedAt').desc())
    return events.withColumn('_rn', F.row_number().over(w)).filter('_rn = 1').drop('_rn')


def history(events, key, cols):
    w = Window.partitionBy(key).orderBy('UpdatedAt')
    attrs = [c for c in cols if c != key]
    hashed = events.withColumn('_hash', F.sha2(F.to_json(F.struct(*attrs)), 256))
    changes = hashed.withColumn('_prev', F.lag('_hash').over(w)).filter(F.col('_prev').isNull() | (F.col('_prev') != F.col('_hash')))
    return (changes.withColumn('EffectiveFrom', F.col('UpdatedAt'))
            .withColumn('EffectiveTo', F.lead('UpdatedAt').over(w))
            .withColumn('IsCurrent', F.col('EffectiveTo').isNull())
            .withColumn('DimensionKey', F.sha2(F.to_json(F.struct(key, 'UpdatedAt')), 256))
            .drop('_hash', '_prev', 'UpdatedAt'))


def synchronize(spark, desired, target, affected, key, identity):
    """Replace affected records only, including obsolete historical versions."""
    if not spark.catalog.tableExists(target):
        desired.write.format('delta').mode('append').saveAsTable(target)
        return
    existing = spark.table(target).join(affected, key, 'left_semi')
    obsolete = existing.join(desired.select(*identity), identity, 'left_anti')
    staged = desired.withColumn('_delete', F.lit(False)).unionByName(
        obsolete.withColumn('_delete', F.lit(True)))
    condition = ' AND '.join(f't.`{c}` = s.`{c}`' for c in identity)
    values = {c: f's.`{c}`' for c in desired.columns}
    (DeltaTable.forName(spark, target).alias('t').merge(staged.alias('s'), condition)
     .whenMatchedDelete(condition='s._delete')
     .whenMatchedUpdate(condition='NOT s._delete', set=values)
     .whenNotMatchedInsert(condition='NOT s._delete', values=values).execute())


def historical_summary(sales, customers, products):
    result = sales

    for dim, key in [
        (customers, 'CustomerID'),
        (products, 'ProductID')
    ]:
        attrs = [
            c for c in dim.columns
            if c not in (
                key,
                'EffectiveFrom',
                'EffectiveTo',
                'IsCurrent',
                'DimensionKey'
            )
        ]

        result = (
            result.alias('s')
            .join(
                dim.alias('d'),
                (F.col('s.' + key) == F.col('d.' + key))
                & (F.col('s.SaleDate') >= F.col('d.EffectiveFrom'))
                & (
                    F.col('d.EffectiveTo').isNull()
                    | (F.col('s.SaleDate') < F.col('d.EffectiveTo'))
                ),
                'inner'
            )
            .select(
                's.*',
                *[F.col('d.' + c).alias(c) for c in attrs]
            )
        )

    return result.withColumn(
        'TotalAmount',
        F.round(F.col('Quantity') * F.col('Price'), 2)
    )
