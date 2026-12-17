"""Bounded ingestion and transformation with independent durable checkpoints."""

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    TimestampType,
    LongType,
)

from src.sample import SCHEMAS
from src.audit import micro_batch
from src.incremental import process_events, table


def source_schema(name):
    return StructType(
        SCHEMAS[name].fields
        + [
            StructField('UpdatedAt', TimestampType()),
            StructField('BatchID', LongType()),
        ]
    )


def ingest(spark, cfg, name):
    root = 'autoloader'

    df = (
        spark.readStream.format('cloudFiles')
        .option('cloudFiles.format', 'json')
        .option('recursiveFileLookup', 'true')
        .option(
            'cloudFiles.schemaLocation',
            cfg.path('raw', f'{root}/schemas/{name}'),
        )
        .option('cloudFiles.schemaEvolutionMode', 'rescue')
        .option('rescuedDataColumn', '_rescued_data')
        .option('cloudFiles.includeExistingFiles', 'true')
        .schema(source_schema(name))
        .load(cfg.path('raw', f'landing/{name}'))
        .select(
            '*',
            F.col('_metadata.file_path').alias('_source_file'),
        )
        .withColumn(
            '_ingested_at',
            F.current_timestamp(),
        )
    )

    query = (
        df.writeStream.format('delta')
        .outputMode('append')
        .option(
            'checkpointLocation',
            cfg.path('raw', f'{root}/bronze/{name}'),
        )
        .trigger(availableNow=True)
        .toTable(
            table(cfg, 'raw', name + '_bronze')
        )
    )

    query.awaitTermination()


def transform(spark, cfg, name, run_id):
    checkpoint = cfg.path(
        'raw',
        f'autoloader/silver/{name}',
    )

    # Stable logical query identity, not Spark's runtime UUID.
    # Preserve the existing checkpoint and audit identity.
    query_id = checkpoint

    def apply_batch(df, epoch):
        with micro_batch(
            df.sparkSession,
            cfg,
            run_id,
            name,
            epoch,
            query_id,
            None,
        ):
            if not df.isEmpty():
                process_events(
                    df.sparkSession,
                    cfg,
                    name,
                    df,
                    run_id=run_id,
                    query_id=query_id,
                    micro_batch_id=epoch,
                )

    query = (
        spark.readStream.table(
            table(cfg, 'raw', name + '_bronze')
        )
        .writeStream.foreachBatch(apply_batch)
        .option('checkpointLocation', checkpoint)
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()