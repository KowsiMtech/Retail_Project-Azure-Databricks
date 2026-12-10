import pytest
from pyspark.sql import SparkSession, functions as F
from src.incremental import resolve
from src.scd import history, current

@pytest.fixture(scope='module')
def spark():
    s = SparkSession.builder.master('local[2]').appName('incremental-tests').config('spark.sql.shuffle.partitions','2').getOrCreate()
    yield s
    s.stop()


def test_late_history_and_replay(spark):
    df = spark.createDataFrame([(1,'Calgary','2026-01-01'),(1,'Toronto','2026-03-01'),(1,'Ottawa','2026-02-01'),(1,'Calgary','2026-01-01')], ['ID','City','UpdatedAt']).withColumn('UpdatedAt', F.to_timestamp('UpdatedAt'))
    good, bad = resolve(df, 'ID', ['ID','City'])
    assert bad.count() == 0
    assert current(good,'ID').first().City == 'Toronto'
    rows = history(good,'ID',['ID','City']).orderBy('EffectiveFrom').collect()
    assert [r.City for r in rows] == ['Calgary','Ottawa','Toronto']
    assert rows[0].EffectiveTo == rows[1].EffectiveFrom
    assert rows[1].EffectiveTo == rows[2].EffectiveFrom
    assert rows[2].IsCurrent


def test_conflicting_timestamp(spark):
    df = spark.createDataFrame([(1,'Calgary','2026-01-01'),(1,'Ottawa','2026-01-01')], ['ID','City','UpdatedAt'])
    good, bad = resolve(df,'ID',['ID','City'])
    assert good.count() == 0
    assert bad.count() == 2
