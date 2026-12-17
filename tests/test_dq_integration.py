"""Regression tests for metadata-driven DQ pipeline integration."""

from datetime import datetime, timezone
from unittest.mock import Mock, patch

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.autoloader import transform
from src.config import Config
from src.data_quality import (
    DQRule,
    RuleSnapshot,
    evaluate_rules,
    invalid_records,
    serialize_rules,
    sha256,
    snapshot_identity,
    valid_records,
)
from src.incremental import (
    prepare,
    process_events,
    standardize_payload,
)
from src.migrations import DQ_BASELINE_RULES


REFERENCE_TIME = datetime(
    2026, 12, 16, 12, 0, 0,
    tzinfo=timezone.utc,
)

EVENT_TIME = "2026-12-16 10:00:00"


# =====================================================
# Fixtures and helpers
# =====================================================


@pytest.fixture(scope="module")
def integration_spark():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("retail-dq-integration-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    yield spark

    spark.stop()


def make_snapshot(dataset_name):
    rules = tuple(
        DQRule(
            rule_id=rule_id,
            rule_version=1,
            dataset_name=definition[0],
            column_name=definition[1],
            rule_type=definition[2],
            operator=definition[3],
            rule_value=definition[4],
        )
        for rule_id, definition
        in DQ_BASELINE_RULES.items()
        if definition[0] == dataset_name
    )

    query_id = f"test/silver/{dataset_name}"

    return RuleSnapshot(
        snapshot_id=snapshot_identity(
            query_id,
            1,
            dataset_name,
        ),
        query_id=query_id,
        micro_batch_id=1,
        dataset_name=dataset_name,
        rules=rules,
        rules_checksum=sha256(
            serialize_rules(rules)
        ),
        created_at=REFERENCE_TIME,
    )


def metadata_prepare(dataset_name, raw):
    typed = standardize_payload(
        dataset_name,
        raw,
    )

    evaluated = evaluate_rules(
        typed,
        make_snapshot(dataset_name),
    )

    return (
        valid_records(evaluated),
        invalid_records(evaluated).select(
            *typed.columns
        ),
    )


def assert_same_records(left, right):
    """Compare small test datasets without complex Spark set operations."""
    from collections import Counter

    assert left.columns == right.columns
    assert left.schema == right.schema

    def canonical_records(df):
        return Counter(
            df.select(
                F.to_json(
                    F.struct(*df.columns),
                    options={"ignoreNullFields": "false"},
                ).alias("record")
            )
            .rdd.map(lambda row: row.record)
            .collect()
        )

    assert canonical_records(left) == canonical_records(right)

# =====================================================
# Test datasets
# =====================================================


def customer_data(spark):
    schema = """
        CustomerID STRING,
        CustomerName STRING,
        City STRING,
        Email STRING,
        RegistrationDate STRING,
        UpdatedAt STRING,
        BatchID STRING
    """

    rows = [
        (
            "1", " Alice ", " Calgary ",
            "alice@example.com",
            "2026-01-01", EVENT_TIME, None,
        ),
        (
            "1", " Alice ", " Calgary ",
            "alice@example.com",
            "2026-01-01", EVENT_TIME, None,
        ),
        (
            "2", "Bob", "Toronto",
            "invalid-email",
            "2026-01-01", EVENT_TIME, None,
        ),
        (
            "3", "   ", "Ottawa",
            "customer@example.com",
            "2026-01-01", EVENT_TIME, None,
        ),
        (
            "0", "David", "Montreal",
            "david@example.com",
            "2026-01-01", EVENT_TIME, None,
        ),
        (
            "5", "Emma", None,
            "emma@example.com",
            "2026-01-01", EVENT_TIME, None,
        ),
        (
            "6", "Frank", "Calgary",
            "frank@example.com",
            "invalid-date", EVENT_TIME, None,
        ),
        (
            "7", "Grace", "Calgary",
            "grace@example.com",
            "2026-01-01", None, None,
        ),
        (
            "invalid-id", "Henry", "Toronto",
            "henry@example.com",
            "2026-01-01", EVENT_TIME, None,
        ),
        (
            "1", "Alice", "Edmonton",
            "alice@example.com",
            "2026-01-01",
            "2026-12-17 10:00:00",
            "2",
        ),
    ]

    return spark.createDataFrame(
        rows,
        schema,
    )


def product_data(spark):
    schema = """
        ProductID STRING,
        ProductName STRING,
        Category STRING,
        Price STRING,
        UpdatedAt STRING,
        BatchID STRING
    """

    rows = [
        (
            "1", " Laptop ", " Electronics ",
            "100.0", EVENT_TIME, None,
        ),
        (
            "1", " Laptop ", " Electronics ",
            "100.0", EVENT_TIME, None,
        ),
        (
            "2", "Book", "Books",
            "-10.0", EVENT_TIME, None,
        ),
        (
            "3", "Desk", "Home",
            "0.0", EVENT_TIME, None,
        ),
        (
            "4", "Phone", "Electronics",
            "NaN", EVENT_TIME, None,
        ),
        (
            "5", "Chair", "Home",
            "Infinity", EVENT_TIME, None,
        ),
        (
            "6", "Monitor", "Electronics",
            "-Infinity", EVENT_TIME, None,
        ),
        (
            "7", "Table", "Home",
            None, EVENT_TIME, None,
        ),
        (
            "8", "Mouse", "Electronics",
            "invalid-price", EVENT_TIME, None,
        ),
        (
            "9", "   ", "Home",
            "20.0", EVENT_TIME, None,
        ),
        (
            "-1", "Keyboard", "Electronics",
            "50.0", EVENT_TIME, None,
        ),
        (
            "1", "Laptop", "Electronics",
            "120.0",
            "2026-12-17 10:00:00",
            "2",
        ),
    ]

    return spark.createDataFrame(
        rows,
        schema,
    )


def sales_data(spark):
    schema = """
        SaleID STRING,
        CustomerID STRING,
        ProductID STRING,
        Quantity STRING,
        SaleDate STRING,
        UpdatedAt STRING,
        BatchID STRING
    """

    rows = [
        (
            "1", "10", "20", "2",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "1", "10", "20", "2",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "2", "10", "20", "0",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "3", "10", "20", "-1",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "4", "0", "20", "2",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "5", "10", "-1", "2",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "6", None, "20", "2",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "7", "10", "20", "invalid",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "8", "10", "20", "2",
            "invalid-date", EVENT_TIME, None,
        ),
        (
            "0", "10", "20", "2",
            "2026-12-15", EVENT_TIME, None,
        ),
        (
            "9", "10", "20", "2",
            "2026-12-15", None, None,
        ),
        (
            "1", "10", "20", "3",
            "2026-12-15",
            "2026-12-17 10:00:00",
            "2",
        ),
    ]

    return spark.createDataFrame(
        rows,
        schema,
    )


# =====================================================
# Behavioral equivalence
# =====================================================


@pytest.mark.parametrize(
    "dataset_name,data_factory,valid_count,invalid_count",
    [
        ("customers", customer_data, 2, 7),
        ("products", product_data, 2, 9),
        ("sales", sales_data, 2, 9),
    ],
)
def test_legacy_and_metadata_validation_equivalence(
    integration_spark,
    dataset_name,
    data_factory,
    valid_count,
    invalid_count,
):
    raw = data_factory(integration_spark)

    legacy_good, legacy_bad = prepare(
        dataset_name,
        raw,
    )

    metadata_good, metadata_bad = metadata_prepare(
        dataset_name,
        raw,
    )

    assert_same_records(
        legacy_good,
        metadata_good,
    )

    assert_same_records(
        legacy_bad,
        metadata_bad,
    )

    assert metadata_good.count() == valid_count
    assert metadata_bad.count() == invalid_count


def test_standardization_preserves_trimming(
    integration_spark,
):
    raw = customer_data(integration_spark)

    typed = standardize_payload(
        "customers",
        raw,
    )

    row = typed.filter(
        "CustomerID = 1 AND City = 'Calgary'"
    ).first()

    assert row.CustomerName == "Alice"
    assert row.City == "Calgary"


def test_standardization_removes_exact_duplicates(
    integration_spark,
):
    raw = customer_data(integration_spark)

    typed = standardize_payload(
        "customers",
        raw,
    )

    assert raw.count() == 10
    assert typed.count() == 9


def test_historical_versions_are_preserved(
    integration_spark,
):
    raw = customer_data(integration_spark)

    good, _ = metadata_prepare(
        "customers",
        raw,
    )

    versions = good.filter(
        "CustomerID = 1"
    )

    assert versions.count() == 2

    assert {
        row.City
        for row in versions.collect()
    } == {
        "Calgary",
        "Edmonton",
    }


def test_optional_batch_id_remains_valid(
    integration_spark,
):
    raw = product_data(integration_spark)

    good, _ = metadata_prepare(
        "products",
        raw,
    )

    assert good.filter(
        F.col("BatchID").isNull()
    ).count() == 1


@pytest.mark.parametrize(
    "dataset_name,data_factory",
    [
        ("customers", customer_data),
        ("products", product_data),
        ("sales", sales_data),
    ],
)
def test_empty_dataset_equivalence(
    integration_spark,
    dataset_name,
    data_factory,
):
    raw = data_factory(
        integration_spark
    ).limit(0)

    legacy_good, legacy_bad = prepare(
        dataset_name,
        raw,
    )

    metadata_good, metadata_bad = metadata_prepare(
        dataset_name,
        raw,
    )

    assert_same_records(
        legacy_good,
        metadata_good,
    )

    assert_same_records(
        legacy_bad,
        metadata_bad,
    )


# =====================================================
# Actual process_events integration
# =====================================================


def test_process_events_preserves_existing_contracts(
    integration_spark,
):
    cfg = Config()
    name = "products"

    typed = standardize_payload(
        name,
        product_data(integration_spark),
    )

    raw = typed.withColumn(
        "_rescued_data",
        F.lit(None).cast("string"),
    )

    rescued = (
        raw.filter("ProductID = 1")
        .limit(1)
        .withColumn(
            "_rescued_data",
            F.lit('{"unexpected":"value"}'),
        )
    )

    raw = raw.unionByName(rescued)

    payload_columns = typed.columns

    business_columns = [
        "ProductID",
        "ProductName",
        "Category",
        "Price",
    ]

    # Reproduce the original pipeline's identity contract.
    legacy_good, legacy_bad = prepare(
        name,
        raw.filter(
            F.col("_rescued_data").isNull()
        ),
    )

    expected_events = (
        legacy_good.withColumn(
            "EventID",
            F.sha2(
                F.to_json(
                    F.struct(
                        *business_columns,
                        "UpdatedAt",
                    )
                ),
                256,
            ),
        )
        .dropDuplicates(["EventID"])
    )

    expected_rejected = (
        legacy_bad.withColumn(
            "_reason",
            F.lit("INVALID_PAYLOAD"),
        )
        .withColumn(
            "_rescued_data",
            F.lit(None).cast("string"),
        )
    )

    expected_rescued = (
        raw.filter(
            F.col("_rescued_data").isNotNull()
        )
        .select(
            *payload_columns,
            "_rescued_data",
        )
        .withColumn(
            "_reason",
            F.lit("RESCUED_DATA"),
        )
    )

    expected_rejected = (
        expected_rejected.unionByName(
            expected_rescued
        )
    )

    expected_rejected = (
        expected_rejected.withColumn(
            "RejectID",
            F.sha2(
                F.to_json(
                    F.struct(
                        *expected_rejected.columns
                    )
                ),
                256,
            ),
        )
        .dropDuplicates(["RejectID"])
    )

    snapshot = make_snapshot(name)

    captured = {}

    def capture_merge(
        spark,
        df,
        target,
        keys,
    ):
        # Materialize records while the evaluated
        # micro-batch remains available.
        captured[target] = (
            df.schema,
            df.collect(),
            keys,
        )

    spark_proxy = Mock()
    spark_proxy.table.return_value = expected_events

    with (
        patch(
            "src.incremental.get_or_create_rule_snapshot",
            return_value=snapshot,
        ) as get_snapshot,
        patch(
            "src.incremental.merge_events",
            side_effect=capture_merge,
        ),
        patch(
            "src.incremental.synchronize"
        ) as synchronize,
        patch(
            "src.incremental.persist_rule_metrics"
        ) as persist_metrics,
    ):
        process_events(
            spark_proxy,
            cfg,
            name,
            raw,
            run_id="run-001",
            query_id=snapshot.query_id,
            micro_batch_id=1,
        )

    get_snapshot.assert_called_once_with(
        spark_proxy,
        cfg,
        snapshot.query_id,
        1,
        name,
    )

    event_target = (
        f"{cfg.catalog}.raw.products_events"
    )

    reject_target = (
        f"{cfg.catalog}.quarantine."
        "products_invalid_autoloader"
    )

    event_schema, event_rows, event_keys = (
        captured[event_target]
    )

    reject_schema, reject_rows, reject_keys = (
        captured[reject_target]
    )

    actual_events = (
        integration_spark.createDataFrame(
            event_rows,
            event_schema,
        )
    )

    actual_rejected = (
        integration_spark.createDataFrame(
            reject_rows,
            reject_schema,
        )
    )

    assert_same_records(
        expected_events,
        actual_events,
    )

    assert_same_records(
        expected_rejected,
        actual_rejected,
    )

    assert event_keys == ["EventID"]
    assert reject_keys == ["RejectID"]

    assert actual_rejected.filter(
        "_reason = 'RESCUED_DATA'"
    ).count() == 1

    assert actual_rejected.filter(
        "_reason = 'INVALID_PAYLOAD'"
    ).count() == 9

    assert not any(
        column.startswith("_dq_")
        for column in actual_events.columns
    )

    assert not any(
        column.startswith("_dq_")
        for column in actual_rejected.columns
    )

    # Conflicts, current dimension and history.
    assert synchronize.call_count == 3

    persist_metrics.assert_called_once()

    metrics = persist_metrics.call_args.args[2]

    metric_rows = metrics.collect()

    assert len(metric_rows) == 11

    # Two valid and nine invalid distinct records.
    # Rescued records are excluded.
    assert all(
        row.evaluated_count == 11
        for row in metric_rows
    )


# =====================================================
# Auto Loader callback integration
# =====================================================


def test_autoloader_passes_microbatch_context():
    spark = Mock()
    cfg = Config()

    name = "products"
    run_id = "run-001"
    epoch = 25

    checkpoint = cfg.path(
        "raw",
        "autoloader/silver/products",
    )

    df = Mock()
    df.isEmpty.return_value = False

    writer = (
        spark.readStream.table
        .return_value.writeStream
    )

    with (
        patch(
            "src.autoloader.micro_batch"
        ),
        patch(
            "src.autoloader.process_events"
        ) as process,
    ):
        transform(
            spark,
            cfg,
            name,
            run_id,
        )

        callback = (
            writer.foreachBatch.call_args.args[0]
        )

        callback(df, epoch)

    process.assert_called_once_with(
        df.sparkSession,
        cfg,
        name,
        df,
        run_id=run_id,
        query_id=checkpoint,
        micro_batch_id=epoch,
    )

    (
        writer.foreachBatch.return_value
        .option.assert_called_once_with(
            "checkpointLocation",
            checkpoint,
        )
    )

    (
        writer.foreachBatch.return_value
        .option.return_value
        .trigger.assert_called_once_with(
            availableNow=True
        )
    )


def test_autoloader_skips_empty_microbatch():
    spark = Mock()
    cfg = Config()

    df = Mock()
    df.isEmpty.return_value = True

    writer = (
        spark.readStream.table
        .return_value.writeStream
    )

    with (
        patch(
            "src.autoloader.micro_batch"
        ),
        patch(
            "src.autoloader.process_events"
        ) as process,
    ):
        transform(
            spark,
            cfg,
            "products",
            "run-empty",
        )

        callback = (
            writer.foreachBatch.call_args.args[0]
        )

        callback(df, 26)

    process.assert_not_called()