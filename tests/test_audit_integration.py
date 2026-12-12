from types import SimpleNamespace

import pytest

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.errors import AnalysisException

from src.audit import event, get_error_details, log_failure


@pytest.fixture(scope="module")
def spark(tmp_path_factory):

    warehouse = tmp_path_factory.mktemp("warehouse")

    builder = (
        SparkSession.builder
        .master("local[2]")
        .appName("retail-audit-integration")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config(
            "spark.jars.repositories",
            "https://repo.maven.apache.org/maven2",
        )
    )

    session = configure_spark_with_delta_pip(
        builder
    ).getOrCreate()

    yield session

    session.stop()


@pytest.fixture
def audit_config(spark):

    spark.sql("CREATE DATABASE IF NOT EXISTS metadata")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS metadata.audit_table (
            run_id STRING,
            stage STRING,
            status STRING,
            dataset STRING,
            row_count LONG,
            error_type STRING,
            event_time TIMESTAMP,
            error_code STRING,
            error_message STRING,
            micro_batch_id BIGINT,
            query_id STRING
        )
        USING DELTA
    """)

    spark.sql("DELETE FROM metadata.audit_table")

    return SimpleNamespace(catalog="spark_catalog")


def test_actual_spark_exception_extraction(spark):

    with pytest.raises(AnalysisException) as captured:

        spark.sql("""
            SELECT *
            FROM nonexistent_retail_customer_dimension
        """).collect()

    error_type, error_code, error_message = get_error_details(
        captured.value
    )

    assert error_type
    assert error_code == "TABLE_OR_VIEW_NOT_FOUND"
    assert error_message


def test_delta_audit_event_persistence(spark, audit_config):

    event(
        spark,
        audit_config,
        "retail-batch-001",
        "ingestion",
        "SUCCEEDED",
        dataset="customers",
        count=20,
    )

    records = (
        spark.table("metadata.audit_table")
        .filter("run_id = 'retail-batch-001'")
        .collect()
    )

    assert len(records) == 1
    assert records[0].status == "SUCCEEDED"
    assert records[0].dataset == "customers"
    assert records[0].row_count == 20
    assert records[0].event_time is not None


def test_delta_failure_event_persistence(spark, audit_config):

    error = ValueError("Sales quantity must be positive")

    log_failure(
        spark,
        audit_config,
        "retail-batch-002",
        "transformation",
        error,
        dataset="sales",
    )

    record = (
        spark.table("metadata.audit_table")
        .filter("run_id = 'retail-batch-002'")
        .first()
    )

    assert record.status == "FAILED"
    assert record.dataset == "sales"
    assert record.error_type == "ValueError"
    assert record.error_code is None
    assert record.error_message == (
        "Sales quantity must be positive"
    )


def test_sensitive_information_not_persisted(spark, audit_config):

    error = RuntimeError(
        "Storage authentication failed: "
        "AccountKey=synthetic-storage-key"
    )

    log_failure(
        spark,
        audit_config,
        "retail-batch-003",
        "ingestion",
        error,
    )

    record = (
        spark.table("metadata.audit_table")
        .filter("run_id = 'retail-batch-003'")
        .first()
    )

    assert "synthetic-storage-key" not in record.error_message
    assert "[REDACTED]" in record.error_message