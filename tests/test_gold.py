"""Regression tests for incremental Gold CDF processing."""

from unittest.mock import Mock, patch

import pytest
from pyspark.sql import SparkSession

from src.config import Config
from src.gold import (
    CDF_SOURCES,
    REPORT_SOURCE,
    affected_report_keys,
    affected_sale_ids,
    checkpoint_path,
    ensure_cdf,
    process_cdf,
    read_cdf,
    refresh_top_customers,
    run_incremental_gold,
    run_incremental_reports,
    synchronize_customer_revenue,
    synchronize_product_revenue,
    synchronize_report_batch,
    synchronize_validated,
    validate_affected,
    validate_sales_coverage,
    validate_unique,
)


@pytest.fixture(scope="module")
def gold_spark():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("retail-gold-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    yield spark

    spark.stop()


@pytest.fixture
def cfg():
    return Config()


@pytest.fixture
def summary(gold_spark):
    return gold_spark.createDataFrame(
        [
            (1, 10, "Alice", 100, "Laptop", 2, 200.0),
            (2, 10, "Alice", 101, "Mouse", 3, 60.0),
            (3, 20, "Bob", 100, "Laptop", 1, 100.0),
            (4, 30, "Carol", 102, "Desk", 2, 300.0),
            (5, 10, "Alice Smith", 100, "Laptop", 1, 100.0),
        ],
        """
        SaleID INT,
        CustomerID INT,
        CustomerName STRING,
        ProductID INT,
        ProductName STRING,
        Quantity INT,
        TotalAmount DOUBLE
        """,
    )


# =====================================================
# CDF configuration
# =====================================================


@pytest.mark.parametrize(
    "name",
    [
        "sales",
        "customers_history",
        "products_history",
        "sales_summary",
    ],
)
def test_checkpoint_path(cfg, name):
    assert checkpoint_path(cfg, name) == cfg.path(
        "raw",
        f"autoloader/gold/{name}",
    )


def test_checkpoint_paths_are_unique(cfg):
    names = [*CDF_SOURCES, REPORT_SOURCE]

    paths = {
        checkpoint_path(cfg, name)
        for name in names
    }

    assert len(paths) == 4


def test_invalid_checkpoint_source(cfg):
    with pytest.raises(ValueError):
        checkpoint_path(cfg, "unknown")


@pytest.mark.parametrize(
    "name",
    list(CDF_SOURCES),
)
def test_read_silver_cdf(cfg, name):
    spark = Mock()

    read_cdf(spark, cfg, name)

    reader = spark.readStream.format.return_value

    spark.readStream.format.assert_called_once_with(
        "delta"
    )

    reader.option.assert_called_once_with(
        "readChangeFeed",
        "true",
    )

    reader.option.return_value.table.assert_called_once_with(
        cfg.table(name)
    )


def test_read_gold_cdf(cfg):
    spark = Mock()

    read_cdf(spark, cfg, REPORT_SOURCE)

    reader = spark.readStream.format.return_value

    reader.option.return_value.table.assert_called_once_with(
        f"{cfg.catalog}.aggregated.sales_summary"
    )


def test_invalid_cdf_source(cfg):
    with pytest.raises(ValueError):
        read_cdf(Mock(), cfg, "unknown")


def test_existing_cdf_is_not_reenabled(cfg):
    spark = Mock()

    spark.catalog.tableExists.return_value = True

    spark.sql.return_value.select.return_value.first.return_value = {
        "properties": {
            "delta.enableChangeDataFeed": "true",
        }
    }

    ensure_cdf(spark, cfg)

    statements = [
        call.args[0]
        for call in spark.sql.call_args_list
    ]

    assert len(statements) == 4

    assert all(
        statement.startswith("DESCRIBE DETAIL")
        for statement in statements
    )


def test_missing_cdf_source_fails(cfg):
    spark = Mock()

    spark.catalog.tableExists.return_value = False

    with pytest.raises(RuntimeError):
        ensure_cdf(spark, cfg)


def test_disabled_cdf_is_enabled(cfg):
    spark = Mock()

    spark.catalog.tableExists.return_value = True

    spark.sql.return_value.select.return_value.first.return_value = {
        "properties": {},
    }

    ensure_cdf(spark, cfg)

    statements = [
        call.args[0]
        for call in spark.sql.call_args_list
    ]

    alterations = [
        statement
        for statement in statements
        if statement.startswith("ALTER TABLE")
    ]

    assert len(alterations) == 4

    assert all(
        "delta.enableChangeDataFeed" in statement
        for statement in alterations
    )


def test_available_now_stream_configuration(cfg):
    spark = Mock()
    handler = Mock()

    with patch(
        "src.gold.read_cdf"
    ) as read:
        process_cdf(
            spark,
            cfg,
            "sales",
            handler,
        )

    writer = read.return_value.writeStream

    writer.foreachBatch.assert_called_once_with(
        handler
    )

    configured = writer.foreachBatch.return_value

    configured.option.assert_called_once_with(
        "checkpointLocation",
        checkpoint_path(cfg, "sales"),
    )

    configured.option.return_value.trigger.assert_called_once_with(
        availableNow=True
    )

    query = (
        configured.option.return_value
        .trigger.return_value
        .start.return_value
    )

    query.awaitTermination.assert_called_once()


# =====================================================
# Affected business keys
# =====================================================


def test_sales_cdf_includes_all_change_types(
    gold_spark,
    cfg,
):
    changes = gold_spark.createDataFrame(
        [
            (1, "insert"),
            (2, "update_preimage"),
            (2, "update_postimage"),
            (3, "delete"),
            (None, "insert"),
        ],
        "SaleID INT, _change_type STRING",
    )

    result = affected_sale_ids(
        Mock(),
        cfg,
        changes,
        "sales",
    )

    assert {
        row.SaleID
        for row in result.collect()
    } == {1, 2, 3}


@pytest.mark.parametrize(
    "source,key,changed_id,expected",
    [
        (
            "customers_history",
            "CustomerID",
            10,
            {1, 2, 5},
        ),
        (
            "products_history",
            "ProductID",
            100,
            {1, 3, 5},
        ),
    ],
)
def test_dimension_changes_find_affected_sales(
    gold_spark,
    cfg,
    summary,
    source,
    key,
    changed_id,
    expected,
):
    spark = Mock()
    spark.table.return_value = summary

    changes = gold_spark.createDataFrame(
        [
            (changed_id, "update_preimage"),
            (changed_id, "update_postimage"),
        ],
        f"{key} INT, _change_type STRING",
    )

    result = affected_sale_ids(
        spark,
        cfg,
        changes,
        source,
    )

    assert {
        row.SaleID
        for row in result.collect()
    } == expected


def test_reporting_keys_include_old_and_new_values(
    gold_spark,
):
    changes = gold_spark.createDataFrame(
        [
            (10, 100, "update_preimage"),
            (20, 101, "update_postimage"),
            (30, 102, "delete"),
            (40, 103, "insert"),
            (None, None, "insert"),
        ],
        """
        CustomerID INT,
        ProductID INT,
        _change_type STRING
        """,
    )

    customers = affected_report_keys(
        changes,
        "CustomerID",
    )

    products = affected_report_keys(
        changes,
        "ProductID",
    )

    assert {
        row.CustomerID
        for row in customers.collect()
    } == {10, 20, 30, 40}

    assert {
        row.ProductID
        for row in products.collect()
    } == {100, 101, 102, 103}


def test_invalid_reporting_key(gold_spark):
    changes = gold_spark.createDataFrame(
        [(1,)],
        "SaleID INT",
    )

    with pytest.raises(ValueError):
        affected_report_keys(
            changes,
            "SaleID",
        )


# =====================================================
# Incremental customer aggregation
# =====================================================


def test_customer_revenue_for_affected_keys(
    gold_spark,
    cfg,
    summary,
):
    spark = Mock()
    spark.table.return_value = summary

    affected = gold_spark.createDataFrame(
        [(10,), (10,)],
        "CustomerID INT",
    )

    captured = {}

    def capture(
        spark,
        desired,
        target,
        keys,
        key,
        identities,
    ):
        captured["rows"] = desired.collect()
        captured["target"] = target
        captured["key"] = key
        captured["identities"] = identities

    with patch(
        "src.gold.synchronize_validated",
        side_effect=capture,
    ):
        synchronize_customer_revenue(
            spark,
            cfg,
            affected,
        )

    actual = {
        (
            row.CustomerID,
            row.CustomerName,
            row.Revenue,
        )
        for row in captured["rows"]
    }

    assert actual == {
        (10, "Alice", 260.0),
        (10, "Alice Smith", 100.0),
    }

    assert captured["target"] == (
        f"{cfg.catalog}.aggregated.customer_revenue"
    )

    assert captured["key"] == "CustomerID"

    assert captured["identities"] == [
        "CustomerID",
        "CustomerName",
    ]


def test_deleted_customer_produces_empty_desired(
    gold_spark,
    cfg,
    summary,
):
    spark = Mock()
    spark.table.return_value = summary

    affected = gold_spark.createDataFrame(
        [(999,)],
        "CustomerID INT",
    )

    def capture(
        spark,
        desired,
        target,
        keys,
        key,
        identities,
    ):
        assert desired.isEmpty()

        assert {
            row.CustomerID
            for row in keys.collect()
        } == {999}

    with patch(
        "src.gold.synchronize_validated",
        side_effect=capture,
    ) as sync:
        synchronize_customer_revenue(
            spark,
            cfg,
            affected,
        )

    sync.assert_called_once()


def test_empty_customer_changes_skip_merge(
    gold_spark,
    cfg,
):
    affected = gold_spark.createDataFrame(
        [],
        "CustomerID INT",
    )

    with patch(
        "src.gold.synchronize_validated"
    ) as sync:
        synchronize_customer_revenue(
            Mock(),
            cfg,
            affected,
        )

    sync.assert_not_called()


# =====================================================
# Incremental product aggregation
# =====================================================


def test_product_metrics_for_affected_keys(
    gold_spark,
    cfg,
    summary,
):
    spark = Mock()
    spark.table.return_value = summary

    affected = gold_spark.createDataFrame(
        [(100,), (100,)],
        "ProductID INT",
    )

    def capture(
        spark,
        desired,
        target,
        keys,
        key,
        identities,
    ):
        rows = desired.collect()

        assert len(rows) == 1

        row = rows[0]

        assert row.ProductID == 100
        assert row.ProductName == "Laptop"
        assert row.UnitsSold == 4
        assert row.Revenue == 400.0

        assert target == (
            f"{cfg.catalog}.aggregated.top_products"
        )

        assert key == "ProductID"

        assert identities == [
            "ProductID",
            "ProductName",
        ]

    with patch(
        "src.gold.synchronize_validated",
        side_effect=capture,
    ) as sync:
        synchronize_product_revenue(
            spark,
            cfg,
            affected,
        )

    sync.assert_called_once()


def test_deleted_product_produces_empty_desired(
    gold_spark,
    cfg,
    summary,
):
    spark = Mock()
    spark.table.return_value = summary

    affected = gold_spark.createDataFrame(
        [(999,)],
        "ProductID INT",
    )

    def capture(
        spark,
        desired,
        target,
        keys,
        key,
        identities,
    ):
        assert desired.isEmpty()

        assert {
            row.ProductID
            for row in keys.collect()
        } == {999}

    with patch(
        "src.gold.synchronize_validated",
        side_effect=capture,
    ) as sync:
        synchronize_product_revenue(
            spark,
            cfg,
            affected,
        )

    sync.assert_called_once()


def test_empty_product_changes_skip_merge(
    gold_spark,
    cfg,
):
    affected = gold_spark.createDataFrame(
        [],
        "ProductID INT",
    )

    with patch(
        "src.gold.synchronize_validated"
    ) as sync:
        synchronize_product_revenue(
            Mock(),
            cfg,
            affected,
        )

    sync.assert_not_called()


# =====================================================
# Replay and correction behavior
# =====================================================


def test_customer_revenue_replay_is_deterministic(
    gold_spark,
    cfg,
    summary,
):
    spark = Mock()
    spark.table.return_value = summary

    affected = gold_spark.createDataFrame(
        [(10,)],
        "CustomerID INT",
    )

    results = []

    def capture(
        spark,
        desired,
        target,
        keys,
        key,
        identities,
    ):
        results.append(
            sorted(
                tuple(row)
                for row in desired.collect()
            )
        )

    with patch(
        "src.gold.synchronize_validated",
        side_effect=capture,
    ):
        for _ in range(2):
            synchronize_customer_revenue(
                spark,
                cfg,
                affected,
            )

    assert len(results) == 2
    assert results[0] == results[1]


def test_product_correction_recalculates_current_total(
    gold_spark,
    cfg,
    summary,
):
    spark = Mock()

    corrected = gold_spark.createDataFrame(
        [
            (1, 10, "Alice", 100, "Laptop", 3, 300.0),
        ],
        summary.schema,
    )

    spark.table.return_value = (
        summary.filter("SaleID != 1")
        .unionByName(corrected)
    )

    affected = gold_spark.createDataFrame(
        [(100,)],
        "ProductID INT",
    )

    def capture(
        spark,
        desired,
        target,
        keys,
        key,
        identities,
    ):
        row = desired.first()

        assert row.UnitsSold == 5
        assert row.Revenue == 500.0

    with patch(
        "src.gold.synchronize_validated",
        side_effect=capture,
    ) as sync:
        synchronize_product_revenue(
            spark,
            cfg,
            affected,
        )

    sync.assert_called_once()


# =====================================================
# Reporting micro-batch orchestration
# =====================================================


def test_report_batch_processes_both_dimensions(
    gold_spark,
    cfg,
):
    changes = gold_spark.createDataFrame(
        [
            (10, 100, "update_preimage"),
            (20, 101, "update_postimage"),
        ],
        """
        CustomerID INT,
        ProductID INT,
        _change_type STRING
        """,
    )

    spark = Mock()

    with (
        patch(
            "src.gold.synchronize_customer_revenue"
        ) as customers,
        patch(
            "src.gold.synchronize_product_revenue"
        ) as products,
    ):
        synchronize_report_batch(
            spark,
            cfg,
            changes,
        )

    customers.assert_called_once()
    products.assert_called_once()

    customer_keys = customers.call_args.args[2]
    product_keys = products.call_args.args[2]

    assert {
        row.CustomerID
        for row in customer_keys.collect()
    } == {10, 20}

    assert {
        row.ProductID
        for row in product_keys.collect()
    } == {100, 101}


def test_empty_report_batch_skips_processing(
    gold_spark,
    cfg,
):
    changes = gold_spark.createDataFrame(
        [],
        "CustomerID INT, ProductID INT",
    )

    with (
        patch(
            "src.gold.synchronize_customer_revenue"
        ) as customers,
        patch(
            "src.gold.synchronize_product_revenue"
        ) as products,
    ):
        synchronize_report_batch(
            Mock(),
            cfg,
            changes,
        )

    customers.assert_not_called()
    products.assert_not_called()


def test_top_customer_ranking(cfg, gold_spark):
    spark = Mock()

    revenue = spark.table.return_value

    with (
        patch("src.gold.validate_unique") as unique,
        patch("src.gold.reconcile") as reconcile,
    ):
        refresh_top_customers(spark, cfg)

    unique.assert_called_once()
    reconcile.assert_called_once()

    revenue.orderBy.assert_called_once()

    ranked = revenue.orderBy.return_value

    ranked.limit.assert_called_once_with(3)

    writer = ranked.limit.return_value.persist.return_value.write

    writer.format.assert_called_once_with("delta")

    writer.format.return_value.mode.assert_called_once_with(
        "overwrite"
    )

    (
        writer.format.return_value
        .mode.return_value
        .saveAsTable.assert_called_once_with(
            f"{cfg.catalog}.aggregated.top_customers"
        )
    )


def test_reporting_stream_precedes_ranking(cfg):
    spark = Mock()

    manager = Mock()

    with (
        patch(
            "src.gold.process_cdf",
            manager.process,
        ),
        patch(
            "src.gold.reconcile_deleted_report_keys",
            manager.reconcile,
        ),
        patch(
            "src.gold.refresh_top_customers",
            manager.refresh,
        ),
    ):
        run_incremental_reports(
            spark,
            cfg,
        )

    assert [
        call[0]
        for call in manager.mock_calls
    ] == [
        "process",
        "reconcile",
        "refresh",
    ]

    assert manager.process.call_args.args[2] == (
        REPORT_SOURCE
    )


def test_gold_execution_order(cfg):
    spark = Mock()
    manager = Mock()

    with (
        patch(
            "src.gold.ensure_cdf",
            manager.ensure,
        ),
        patch(
            "src.gold.initialize_gold",
            manager.initialize,
        ),
        patch(
            "src.gold.process_cdf",
            manager.process,
        ),
        patch(
            "src.gold.reconcile_deleted_sales",
            manager.reconcile,
        ),
        patch(
            "src.gold.run_incremental_reports",
            manager.reports,
        ),
    ):
        run_incremental_gold(
            spark,
            cfg,
        )

    assert [
        call[0]
        for call in manager.mock_calls
    ] == [
        "ensure",
        "initialize",
        "process",
        "process",
        "process",
        "reconcile",
        "reports",
    ]

    sources = [
        call.args[2]
        for call in manager.process.call_args_list
    ]

    assert sources == list(CDF_SOURCES)

# Affected-key validation

@pytest.mark.parametrize("rows, message", [([(1,), (1,)], "Duplicate"), ([(None,)], "Null")])
def test_invalid_identity(gold_spark, rows, message):
    df = gold_spark.createDataFrame(rows, "SaleID INT")
    with pytest.raises(ValueError, match=message):
        validate_unique(df, ["SaleID"], "sales")


def test_valid_identity(gold_spark):
    validate_unique(gold_spark.createDataFrame([(1,), (2,)], "SaleID INT"), ["SaleID"], "sales")


@pytest.mark.parametrize("actual_rows, valid", [([(1, 10), (2, 20)], True), ([(1, 99), (2, 20)], False), ([(2, 20)], False), ([(1, 10), (1, 10)], False)])
def test_affected_reconciliation(gold_spark, actual_rows, valid):
    spark = Mock()
    schema = "SaleID INT, Quantity INT"
    expected = gold_spark.createDataFrame([(1, 10)], schema)
    spark.table.return_value = gold_spark.createDataFrame(actual_rows, schema)
    affected = expected.select("SaleID")
    if valid:
        validate_affected(spark, expected, "target", affected, "SaleID")
    else:
        with pytest.raises(ValueError, match="Affected-key validation failed"):
            validate_affected(spark, expected, "target", affected, "SaleID")


@pytest.mark.parametrize("summary_ids,pending_ids,valid", [([1], [2], True), ([1], [1, 2], False), ([1], [], False), ([1, 3], [2], False)])
def test_sales_coverage(gold_spark, summary_ids, pending_ids, valid):
    def frame(ids):
        return gold_spark.createDataFrame([(i,) for i in ids], "SaleID INT")
    args = (frame([1, 2]), frame(summary_ids), frame(pending_ids))
    if valid:
        validate_sales_coverage(*args)
    else:
        with pytest.raises(ValueError, match="coverage"):
            validate_sales_coverage(*args)


@pytest.mark.parametrize("failure", [None, "unique", "merge", "validate"])
def test_validated_merge_order(failure):
    spark, desired, affected = Mock(), Mock(), Mock()
    cached = desired.persist.return_value
    manager = Mock()
    if failure:
        getattr(manager, failure).side_effect = ValueError("failure")
    with (
        patch("src.gold.validate_unique", manager.unique),
        patch("src.gold.synchronize", manager.merge),
        patch("src.gold.validate_affected", manager.validate),
    ):
        args = (spark, desired, "target", affected, "SaleID", ["SaleID"])
        if failure:
            with pytest.raises(ValueError, match="failure"):
                synchronize_validated(*args)
        else:
            synchronize_validated(*args)
    expected = ["unique", "merge", "validate"]
    if failure:
        expected = expected[:expected.index(failure) + 1]
    assert [call[0] for call in manager.mock_calls] == expected
    cached.unpersist.assert_called_once()


def test_reporting_callback_uses_batch_session(cfg):
    spark, changes = Mock(), Mock()
    with (
        patch("src.gold.process_cdf") as process,
        patch("src.gold.reconcile_deleted_report_keys"),
        patch("src.gold.refresh_top_customers"),
        patch("src.gold.synchronize_report_batch") as sync,
    ):
        run_incremental_reports(spark, cfg)
        process.call_args.args[3](changes, 0)
        sync.assert_called_once_with(changes.sparkSession, cfg, changes)


def test_silver_callbacks_use_batch_session_and_source(cfg):
    spark, changes = Mock(), Mock()
    with (
        patch("src.gold.ensure_cdf"),
        patch("src.gold.initialize_gold"),
        patch("src.gold.process_cdf") as process,
        patch("src.gold.reconcile_deleted_sales"),
        patch("src.gold.run_incremental_reports"),
        patch("src.gold.affected_sale_ids") as keys,
        patch("src.gold.synchronize_sales") as sync,
    ):
        run_incremental_gold(spark, cfg)
        for call in process.call_args_list:
            source, handler = call.args[2:4]
            handler(changes, 0)
            keys.assert_called_with(changes.sparkSession, cfg, changes, source)
            sync.assert_called_with(changes.sparkSession, cfg, keys.return_value)
