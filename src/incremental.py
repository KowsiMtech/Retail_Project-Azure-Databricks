"""Business-event processing for bounded Delta streaming micro-batches."""

from contextlib import contextmanager

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.audit import event, log_failure, get_error_details
from src.data_quality import (
    calculate_rule_metrics,
    evaluate_rules,
    get_or_create_rule_snapshot,
    invalid_records,
    persist_rule_metrics,
    valid_records,
)
from src.quality import reconcile
from src.sample import SCHEMAS, generate
from src.scd import current, history, synchronize


NAMES = ('customers', 'products', 'sales')


def table(cfg, schema, name):
    return f'{cfg.catalog}.{schema}.{name}'


def merge_events(spark, df, target, keys):
    if not spark.catalog.tableExists(target):
        df.write.format('delta').mode('append').saveAsTable(target)
        return

    condition = ' AND '.join(
        f't.`{k}` = s.`{k}`'
        for k in keys
    )

    (
        DeltaTable.forName(spark, target)
        .alias('t')
        .merge(df.alias('s'), condition)
        .whenNotMatchedInsertAll()
        .execute()
    )


def replace(df, target):
    (
        df.write.format('delta')
        .mode('overwrite')
        .option('overwriteSchema', 'true')
        .saveAsTable(target)
    )


def demo(spark, cfg, batch):
    """Deterministic demo feed. Batch 2 changes a dimension; batch 3 arrives late."""

    if batch not in (1, 2, 3):
        raise ValueError('Demo supports batches 1 through 3')

    for name, df in generate(spark).items():
        key = SCHEMAS[name].fields[0].name

        if batch != 1:
            df = df.filter(F.col(key) == 1)

            if name == 'customers':
                df = df.withColumn(
                    'City',
                    F.lit(
                        'Ottawa' if batch == 2 else 'Montreal'
                    ),
                )

            elif name == 'products':
                df = df.withColumn(
                    'Price',
                    F.lit(
                        12.0 if batch == 2 else 8.0
                    ),
                )

            else:
                df = df.withColumn(
                    'SaleID',
                    F.lit(40 + batch),
                )

        day = {
            1: '2026-01-01',
            2: '2026-03-01',
            3: '2026-02-01',
        }[batch]

        df = (
            df.withColumn(
                'UpdatedAt',
                F.to_timestamp(F.lit(day)),
            )
            .withColumn(
                'BatchID',
                F.lit(batch).cast('long'),
            )
        )

        path = cfg.path(
            'raw',
            f'incremental/{batch}/{name}',
        )

        # Immutable batch contract:
        # reruns verify rather than overwrite.
        try:
            old = spark.read.format('delta').load(path)

        except Exception as exc:
            code = get_error_details(exc)[1]

            if code not in (
                'PATH_NOT_FOUND',
                'DELTA_TABLE_NOT_FOUND',
                'DELTA_MISSING_DELTA_TABLE',
            ):
                raise

            df.write.format('delta').mode('append').save(path)

        else:
            reconcile(df, old)


def standardize_payload(name, raw):
    """Cast, trim and deduplicate events before quality evaluation."""

    typed = raw.select(
        *[
            F.expr(
                f'try_cast(`{field.name}` '
                f'as {field.dataType.simpleString()})'
            ).alias(field.name)
            for field in SCHEMAS[name]
        ],
        F.expr(
            'try_cast(UpdatedAt as timestamp)'
        ).alias('UpdatedAt'),
        F.expr(
            'try_cast(BatchID as bigint)'
        ).alias('BatchID'),
    )

    for field in SCHEMAS[name]:
        if field.dataType.simpleString() == 'string':
            typed = typed.withColumn(
                field.name,
                F.trim(F.col(field.name)),
            )

    return typed.dropDuplicates()


def prepare(name, raw):
    """Legacy hardcoded validation retained for backward compatibility."""

    cols = SCHEMAS[name].fieldNames()
    key = cols[0]

    typed = standardize_payload(name, raw)

    # Validate individual payloads without rejecting
    # legitimate historical versions.
    valid = F.col(key) > 0

    for column in cols + ['UpdatedAt']:
        valid = valid & F.col(column).isNotNull()

    for field in SCHEMAS[name]:
        if field.dataType.simpleString() == 'string':
            valid = valid & (
                F.length(field.name) > 0
            )

    if name == 'customers':
        valid = valid & F.col('Email').rlike(
            r'^[^@ ]+@[^@ ]+\.[^@ ]+$'
        )

    elif name == 'products':
        valid = (
            valid
            & (F.col('Price') > 0)
            & (F.col('Price') < float('inf'))
            & ~F.isnan('Price')
        )

    else:
        valid = (
            valid
            & (F.col('Quantity') > 0)
            & (F.col('CustomerID') > 0)
            & (F.col('ProductID') > 0)
        )

    valid = F.coalesce(
        valid,
        F.lit(False),
    )

    return (
        typed.filter(valid),
        typed.filter(~valid),
    )


def resolve(events, key, cols):
    """Quarantine ambiguous business key/time pairs, including cross-batch conflicts."""

    payload = events.select(
        *cols,
        'UpdatedAt',
    ).distinct()

    conflicts = (
        payload.groupBy(key, 'UpdatedAt')
        .count()
        .filter('count > 1')
        .select(key, 'UpdatedAt')
    )

    return (
        payload.join(
            conflicts,
            [key, 'UpdatedAt'],
            'left_anti',
        ),
        payload.join(
            conflicts,
            [key, 'UpdatedAt'],
            'left_semi',
        ),
    )


def process_events(
    spark,
    cfg,
    name,
    raw,
    *,
    run_id,
    query_id,
    micro_batch_id,
):
    """Process one micro-batch using versioned metadata-driven quality rules."""

    cols = SCHEMAS[name].fieldNames()
    key = cols[0]

    payload_columns = [
        *cols,
        'UpdatedAt',
        'BatchID',
    ]

    # BatchID remains optional legacy provenance,
    # not a watermark.

    # Pin the rule configuration before processing.
    # A retry of the same micro-batch reuses its snapshot.
    snapshot = get_or_create_rule_snapshot(
        spark,
        cfg,
        query_id,
        micro_batch_id,
        name,
    )

    # Rescued records follow the existing quarantine path.
    # They are excluded from business-rule evaluation.
    non_rescued = raw.filter(
        F.col('_rescued_data').isNull()
    )

    typed = standardize_payload(
        name,
        non_rescued,
    )

    evaluated = evaluate_rules(
        typed,
        snapshot,
    ).persist()

    try:
        # Metrics are calculated against standardized,
        # distinct, non-rescued records.
        metrics = calculate_rule_metrics(
            evaluated,
            snapshot,
            run_id,
        )

        # Explicit projection prevents internal DQ columns
        # from changing existing table schemas or hashes.
        good = valid_records(
            evaluated
        ).select(*payload_columns)

        bad = invalid_records(
            evaluated
        ).select(*payload_columns)

        # Preserve the existing quarantine contract.
        rejected = (
            bad.withColumn(
                '_reason',
                F.lit('INVALID_PAYLOAD'),
            )
            .withColumn(
                '_rescued_data',
                F.lit(None).cast('string'),
            )
        )

        rescued = (
            raw.filter(
                F.col('_rescued_data').isNotNull()
            )
            .select(
                *payload_columns,
                '_rescued_data',
            )
            .withColumn(
                '_reason',
                F.lit('RESCUED_DATA'),
            )
        )

        rejected = rejected.unionByName(rescued)

        # Explicitly preserve the original RejectID
        # input columns and ordering.
        reject_columns = [
            *payload_columns,
            '_reason',
            '_rescued_data',
        ]

        rejected = rejected.select(
            *reject_columns
        )

        rejected = (
            rejected.withColumn(
                'RejectID',
                F.sha2(
                    F.to_json(
                        F.struct(*reject_columns)
                    ),
                    256,
                ),
            )
            .dropDuplicates(['RejectID'])
        )

        merge_events(
            spark,
            rejected,
            table(
                cfg,
                'quarantine',
                name + '_invalid_autoloader',
            ),
            ['RejectID'],
        )

        # Preserve the original event identity contract.
        ledger = table(
            cfg,
            'raw',
            name + '_events',
        )

        good = (
            good.withColumn(
                'EventID',
                F.sha2(
                    F.to_json(
                        F.struct(
                            *cols,
                            'UpdatedAt',
                        )
                    ),
                    256,
                ),
            )
            .dropDuplicates(['EventID'])
        )

        merge_events(
            spark,
            good,
            ledger,
            ['EventID'],
        )

        affected = good.select(key).distinct()

        resolved, conflicts = resolve(
            spark.table(ledger).join(
                affected,
                key,
                'left_semi',
            ),
            key,
            cols,
        )

        synchronize(
            spark,
            conflicts,
            table(
                cfg,
                'quarantine',
                name + '_conflicts',
            ),
            affected,
            key,
            cols + ['UpdatedAt'],
        )

        synchronize(
            spark,
            current(resolved, key),
            cfg.table(name),
            affected,
            key,
            [key],
        )

        if name != 'sales':
            synchronize(
                spark,
                history(
                    resolved,
                    key,
                    cols,
                ),
                cfg.table(
                    name + '_history'
                ),
                affected,
                key,
                ['DimensionKey'],
            )

        # Persist metrics after successful business writes.
        # If this fails, the micro-batch fails and retries
        # using the same rule snapshot and result identities.
        persist_rule_metrics(
            spark,
            cfg,
            metrics,
        )

    finally:
        evaluated.unpersist()


def reports(spark, cfg):
    from src.scd import historical_summary

    sales = spark.table(
        cfg.table('sales')
    ).drop('UpdatedAt')

    summary = historical_summary(
        sales,
        spark.table(
            cfg.table('customers_history')
        ),
        spark.table(
            cfg.table('products_history')
        ),
    )

    pending = sales.join(
        summary.select('SaleID'),
        'SaleID',
        'left_anti',
    )

    top_c = (
        summary.groupBy(
            'CustomerID',
            'CustomerName',
        )
        .agg(
            F.sum('TotalAmount').alias('Revenue')
        )
        .orderBy(
            F.desc('Revenue'),
            'CustomerID',
        )
        .limit(3)
    )

    top_p = (
        summary.groupBy(
            'ProductID',
            'ProductName',
        )
        .agg(
            F.sum('Quantity').alias('UnitsSold'),
            F.sum('TotalAmount').alias('Revenue'),
        )
    )

    return {
        'sales_summary': summary,
        'top_customers': top_c,
        'top_products': top_p,
    }, pending


@contextmanager
def audited(spark, cfg, run_id, stage):
    try:
        event(
            spark,
            cfg,
            run_id,
            stage,
            'STARTED',
        )

        yield

        event(
            spark,
            cfg,
            run_id,
            stage,
            'SUCCEEDED',
        )

    except Exception as exc:
        log_failure(
            spark,
            cfg,
            run_id,
            stage,
            exc,
        )

        raise