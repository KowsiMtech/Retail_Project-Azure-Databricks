"""Single-writer arrival watermark; commit only after successful validation."""
from delta.tables import DeltaTable


def watermark(spark, cfg):
    rows = spark.table(f'{cfg.catalog}.metadata.incremental_state').collect()
    if len(rows) != 1 or rows[0].batch_id < 0:
        raise ValueError('Invalid incremental control state')
    return rows[0].batch_id


def check_batch(previous, batch):
    if batch < 1 or batch not in (previous, previous + 1):
        raise ValueError('Expected next batch or replay of last committed batch')


def commit(spark, cfg, batch, run_id):
    previous = watermark(spark, cfg)
    check_batch(previous, batch)
    source = spark.createDataFrame([(batch, run_id)], 'batch_id long, run_id string')
    (DeltaTable.forName(spark, f'{cfg.catalog}.metadata.incremental_state').alias('t')
     .merge(source.alias('s'), 't.batch_id <= s.batch_id')
     .whenMatchedUpdate(set={'batch_id': 's.batch_id', 'run_id': 's.run_id',
                             'completed_at': 'current_timestamp()'}).execute())
