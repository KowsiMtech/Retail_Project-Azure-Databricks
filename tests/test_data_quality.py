"""Tests for the reusable metadata-driven data quality engine."""

from dataclasses import replace
from datetime import date, datetime, timezone
from unittest.mock import Mock, patch

import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.config import Config
from src.data_quality import (
    DQRule,
    RuleSnapshot,
    build_rule_expression,
    calculate_rule_metrics,
    dataset_columns,
    deserialize_rules,
    evaluate_rules,
    get_or_create_rule_snapshot,
    invalid_records,
    load_active_rules,
    metadata_table,
    metric_identity,
    read_rule_snapshot,
    serialize_rules,
    sha256,
    snapshot_identity,
    validate_rule,
    validate_rules,
    valid_records,
)
from src.migrations import DQ_BASELINE_RULES


REFERENCE_TIME = datetime(
    2026, 12, 16, 12, 0, 0,
    tzinfo=timezone.utc,
)

QUERY_ID = "test/silver/products"


# =====================================================
# Test fixtures and helpers
# =====================================================


@pytest.fixture(scope="module")
def dq_spark():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("retail-data-quality-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    yield spark

    spark.stop()


def baseline_rules(dataset_name):
    return tuple(
        DQRule(
            rule_id=rule_id,
            rule_version=1,
            dataset_name=definition[0],
            column_name=definition[1],
            rule_type=definition[2],
            operator=definition[3],
            rule_value=definition[4],
        )
        for rule_id, definition in DQ_BASELINE_RULES.items()
        if definition[0] == dataset_name
    )


def make_rule(
    dataset_name="products",
    column_name="Price",
    rule_type="COMPARISON",
    operator="GT",
    rule_value="0",
):
    return DQRule(
        rule_id="TEST_001",
        rule_version=1,
        dataset_name=dataset_name,
        column_name=column_name,
        rule_type=rule_type,
        operator=operator,
        rule_value=rule_value,
    )


def make_snapshot(dataset_name="products", rules=None):
    if rules is None:
        rules = baseline_rules(dataset_name)

    query_id = f"test/silver/{dataset_name}"

    return RuleSnapshot(
        snapshot_id=snapshot_identity(
            query_id,
            10,
            dataset_name,
        ),
        query_id=query_id,
        micro_batch_id=10,
        dataset_name=dataset_name,
        rules=rules,
        rules_checksum=sha256(
            serialize_rules(rules)
        ),
        created_at=REFERENCE_TIME,
    )


def typed_schema(dataset_name):
    return StructType(
        [
            StructField(name, data_type, True)
            for name, data_type
            in dataset_columns(dataset_name).items()
        ]
    )


def product_data(spark):
    return spark.createDataFrame(
        [
            (
                1, "Laptop", "Electronics",
                100.0, REFERENCE_TIME, None,
            ),
            (
                2, "Book", "Books",
                -10.0, REFERENCE_TIME, None,
            ),
            (
                3, "Desk", "Home",
                None, REFERENCE_TIME, None,
            ),
            (
                4, "Phone", "Electronics",
                float("nan"), REFERENCE_TIME, None,
            ),
            (
                5, "Chair", "Home",
                float("inf"), REFERENCE_TIME, None,
            ),
            (
                6, "", "Home",
                20.0, REFERENCE_TIME, None,
            ),
            (
                7, "Monitor", "Electronics",
                float("-inf"), REFERENCE_TIME, None,
            ),
        ],
        schema=typed_schema("products"),
    )


# =====================================================
# Environment isolation
# =====================================================


def test_dev_metadata_table():
    assert metadata_table(Config(), "dq_rules") == (
        "retail_sales_v2_dev.metadata.dq_rules"
    )


def test_prod_metadata_table():
    cfg = Config(
        account="stretailplatformprod001",
        catalog="retail_sales_v2_prod",
        scope="",
    )

    assert metadata_table(cfg, "dq_rules") == (
        "retail_sales_v2_prod.metadata.dq_rules"
    )


def test_reject_unrelated_catalog():
    with pytest.raises(
        ValueError,
        match="Unsupported DQ catalog",
    ):
        metadata_table(
            Config(catalog="retail_dev"),
            "dq_rules",
        )


def test_reject_unknown_metadata_table():
    with pytest.raises(
        ValueError,
        match="Unsupported DQ metadata table",
    ):
        metadata_table(Config(), "unknown")


def test_reject_unknown_dataset():
    with pytest.raises(
        ValueError,
        match="Unsupported DQ dataset",
    ):
        dataset_columns("unknown")


def test_dataset_event_columns():
    columns = dataset_columns("products")

    assert columns["ProductID"] == IntegerType()
    assert columns["Price"] == DoubleType()
    assert columns["UpdatedAt"] == TimestampType()
    assert columns["BatchID"] == LongType()


# =====================================================
# Rule configuration validation
# =====================================================


@pytest.mark.parametrize(
    "dataset_name,expected_count",
    [
        ("customers", 11),
        ("products", 11),
        ("sales", 10),
    ],
)
def test_baseline_rules_are_valid(
    dataset_name,
    expected_count,
):
    rules = baseline_rules(dataset_name)

    assert len(rules) == expected_count

    validate_rules(dataset_name, rules)


def test_missing_active_rules():
    with pytest.raises(
        ValueError,
        match="No active DQ rules",
    ):
        validate_rules("products", ())


def test_missing_required_rule():
    rules = baseline_rules("products")[:-1]

    with pytest.raises(
        ValueError,
        match="Missing required DQ rules",
    ):
        validate_rules("products", rules)


def test_duplicate_active_rule():
    rules = baseline_rules("products")

    duplicate = replace(
        rules[0],
        rule_version=2,
    )

    with pytest.raises(
        ValueError,
        match="Multiple active DQ rules",
    ):
        validate_rules(
            "products",
            rules + (duplicate,),
        )


def test_future_rule_version_allowed():
    rules = baseline_rules("products")

    updated = (
        replace(rules[0], rule_version=2),
    ) + rules[1:]

    validate_rules("products", updated)


def test_rule_dataset_mismatch():
    rules = baseline_rules("customers")

    with pytest.raises(
        ValueError,
        match="DQ rule dataset mismatch",
    ):
        validate_rules("products", rules)


@pytest.mark.parametrize(
    "changes",
    [
        {"rule_id": ""},
        {"rule_id": "invalid rule"},
        {"rule_version": 0},
        {"rule_version": -1},
        {"rule_version": True},
        {"rule_version": 2**31},
        {"column_name": "UnknownColumn"},
        {"rule_type": "ARBITRARY_SQL"},
        {"operator": "UNKNOWN"},
        {"rule_value": None},
        {"rule_value": "invalid"},
        {"rule_value": "NaN"},
        {"rule_value": "Infinity"},
    ],
)
def test_invalid_rule_configuration(changes):
    rule = replace(
        make_rule(),
        **changes,
    )

    with pytest.raises(ValueError):
        validate_rule(rule)


def test_unexpected_operator():
    rule = make_rule(
        rule_type="NOT_NULL",
        operator="GT",
        rule_value=None,
    )

    with pytest.raises(
        ValueError,
        match="Unexpected operator",
    ):
        validate_rule(rule)


def test_unexpected_rule_value():
    rule = make_rule(
        rule_type="NOT_NULL",
        operator=None,
        rule_value="10",
    )

    with pytest.raises(
        ValueError,
        match="Unexpected rule value",
    ):
        validate_rule(rule)


def test_string_rule_on_numeric_column():
    rule = make_rule(
        rule_type="NOT_EMPTY",
        operator=None,
        rule_value=None,
    )

    with pytest.raises(
        ValueError,
        match="String rule requires string column",
    ):
        validate_rule(rule)


def test_numeric_rule_on_string_column():
    rule = make_rule(
        column_name="ProductName",
        rule_type="NOT_NAN",
        operator=None,
        rule_value=None,
    )

    with pytest.raises(
        ValueError,
        match="Floating-point rule",
    ):
        validate_rule(rule)


def test_invalid_regex():
    rule = make_rule(
        column_name="ProductName",
        rule_type="REGEX",
        operator=None,
        rule_value="[",
    )

    with pytest.raises(Exception) as error:
        validate_rule(rule)

    assert error.type.__module__ == "re"


@pytest.mark.parametrize(
    "value",
    [
        "[]",
        "[1]",
        "[1, 2, 3]",
        "[100, 1]",
        "invalid",
    ],
)
def test_invalid_range(value):
    rule = make_rule(
        rule_type="BETWEEN",
        operator=None,
        rule_value=value,
    )

    with pytest.raises(ValueError):
        validate_rule(rule)


def test_integer_rule_rejects_fraction():
    rule = make_rule(
        column_name="ProductID",
        rule_value="1.5",
    )

    with pytest.raises(ValueError):
        validate_rule(rule)


def test_integer_rule_rejects_overflow():
    rule = make_rule(
        column_name="ProductID",
        rule_value=str(2**31),
    )

    with pytest.raises(ValueError):
        validate_rule(rule)


def test_negative_length_rejected():
    rule = make_rule(
        column_name="ProductName",
        rule_type="MIN_LENGTH",
        operator=None,
        rule_value="-1",
    )

    with pytest.raises(ValueError):
        validate_rule(rule)


def test_temporal_rule_on_numeric_column():
    rule = make_rule(
        rule_type="NOT_FUTURE",
        operator=None,
        rule_value=None,
    )

    with pytest.raises(
        ValueError,
        match="Temporal rule",
    ):
        validate_rule(rule)


# =====================================================
# Rule serialization and deterministic identities
# =====================================================


def test_rule_serialization_round_trip():
    rules = baseline_rules("products")

    restored = deserialize_rules(
        serialize_rules(rules)
    )

    assert restored == tuple(
        sorted(
            rules,
            key=lambda rule: (
                rule.rule_id,
                rule.rule_version,
            ),
        )
    )


def test_serialization_is_order_independent():
    rules = baseline_rules("products")

    assert serialize_rules(rules) == serialize_rules(
        tuple(reversed(rules))
    )


def test_checksum_changes_with_rule_version():
    rules = baseline_rules("products")

    changed = (
        replace(rules[0], rule_version=2),
    ) + rules[1:]

    assert sha256(
        serialize_rules(rules)
    ) != sha256(
        serialize_rules(changed)
    )


def test_snapshot_identity_is_deterministic():
    first = snapshot_identity(
        QUERY_ID, 10, "products"
    )

    second = snapshot_identity(
        QUERY_ID, 10, "products"
    )

    assert first == second
    assert len(first) == 64


def test_snapshot_identity_changes_by_microbatch():
    assert snapshot_identity(
        QUERY_ID, 10, "products"
    ) != snapshot_identity(
        QUERY_ID, 11, "products"
    )


def test_snapshot_identity_changes_by_query():
    assert snapshot_identity(
        "query-a", 10, "products"
    ) != snapshot_identity(
        "query-b", 10, "products"
    )


@pytest.mark.parametrize(
    "batch_id",
    [-1, True, "10", 2**63],
)
def test_invalid_microbatch_identity(batch_id):
    with pytest.raises(ValueError):
        snapshot_identity(
            QUERY_ID,
            batch_id,
            "products",
        )


def test_empty_query_identity():
    with pytest.raises(ValueError):
        snapshot_identity(
            "",
            10,
            "products",
        )


def test_metric_identity_is_deterministic():
    snapshot = make_snapshot()
    rule = snapshot.rules[0]

    assert metric_identity(
        snapshot, rule
    ) == metric_identity(
        snapshot, rule
    )


def test_metric_identity_changes_by_rule_version():
    snapshot = make_snapshot()
    rule = snapshot.rules[0]

    updated = replace(
        rule,
        rule_version=2,
    )

    assert metric_identity(
        snapshot, rule
    ) != metric_identity(
        snapshot, updated
    )


# =====================================================
# Active metadata loading
# =====================================================


def test_missing_metadata_table():
    spark = Mock()

    spark.catalog.tableExists.return_value = False

    with pytest.raises(
        RuntimeError,
        match="Missing DQ metadata table",
    ):
        load_active_rules(
            spark,
            Config(),
            "products",
        )


def test_load_active_rules(dq_spark):
    spark = Mock()

    spark.catalog.tableExists.return_value = True

    rules = baseline_rules("products")

    rows = [
        Mock(
            rule_id=rule.rule_id,
            rule_version=rule.rule_version,
            dataset_name=rule.dataset_name,
            column_name=rule.column_name,
            rule_type=rule.rule_type,
            operator=rule.operator,
            rule_value=rule.rule_value,
        )
        for rule in rules
    ]

    query = spark.table.return_value
    query = query.filter.return_value
    query = query.select.return_value
    query = query.orderBy.return_value
    query.collect.return_value = rows

    result = load_active_rules(
        spark,
        Config(),
        "products",
    )

    assert result == rules


# =====================================================
# Rule snapshot consistency
# =====================================================


def test_existing_snapshot_is_reused():
    spark = Mock()
    cfg = Config()

    snapshot = make_snapshot()

    with (
        patch(
            "src.data_quality.read_rule_snapshot",
            return_value=snapshot,
        ),
        patch(
            "src.data_quality.load_active_rules"
        ) as load,
        patch(
            "src.data_quality.DeltaTable.forName"
        ) as delta,
    ):
        result = get_or_create_rule_snapshot(
            spark,
            cfg,
            snapshot.query_id,
            snapshot.micro_batch_id,
            snapshot.dataset_name,
        )

    assert result == snapshot

    load.assert_not_called()
    delta.assert_not_called()


def test_new_snapshot_is_persisted():
    spark = Mock()
    cfg = Config()

    snapshot = make_snapshot()

    with (
        patch(
            "src.data_quality.read_rule_snapshot",
            side_effect=[None, snapshot],
        ) as read,
        patch(
            "src.data_quality.load_active_rules",
            return_value=snapshot.rules,
        ) as load,
        patch(
            "src.data_quality.DeltaTable.forName"
        ) as delta,
    ):
        result = get_or_create_rule_snapshot(
            spark,
            cfg,
            snapshot.query_id,
            snapshot.micro_batch_id,
            snapshot.dataset_name,
        )

    assert result == snapshot

    assert read.call_count == 2

    load.assert_called_once_with(
        spark,
        cfg,
        "products",
    )

    spark.createDataFrame.assert_called_once()

    delta.assert_called_once_with(
        spark,
        "retail_sales_v2_dev.metadata.dq_batch_rules",
    )

    merge = (
        delta.return_value
        .alias.return_value
        .merge.return_value
    )

    (
        merge.whenNotMatchedInsertAll
        .return_value.execute
        .assert_called_once()
    )


def test_snapshot_checksum_mismatch(dq_spark):
    spark = Mock()

    spark.catalog.tableExists.return_value = True

    snapshot = make_snapshot()

    row = Mock(
        query_id=snapshot.query_id,
        micro_batch_id=snapshot.micro_batch_id,
        dataset_name=snapshot.dataset_name,
        rules_json=serialize_rules(snapshot.rules),
        rules_checksum="incorrect-checksum",
        created_at=REFERENCE_TIME,
    )

    (
        spark.table.return_value
        .filter.return_value
        .limit.return_value
        .collect.return_value
    ) = [row]

    with pytest.raises(
        RuntimeError,
        match="DQ snapshot checksum mismatch",
    ):
        read_rule_snapshot(
            spark,
            Config(),
            snapshot.query_id,
            snapshot.micro_batch_id,
            snapshot.dataset_name,
        )


def test_duplicate_snapshots_rejected(dq_spark):
    spark = Mock()

    spark.catalog.tableExists.return_value = True

    (
        spark.table.return_value
        .filter.return_value
        .limit.return_value
        .collect.return_value
    ) = [Mock(), Mock()]

    with pytest.raises(
        RuntimeError,
        match="Duplicate DQ snapshots",
    ):
        read_rule_snapshot(
            spark,
            Config(),
            QUERY_ID,
            10,
            "products",
        )


# =====================================================
# Spark expression tests — all 13 rule types
# =====================================================


@pytest.mark.parametrize(
    "column_name,rule_type,operator,value,"
    "data_type,inputs,expected",
    [
        (
            "ProductID", "NOT_NULL", None, None,
            IntegerType(),
            [1, None, 0],
            [True, False, True],
        ),
        (
            "ProductName", "NOT_EMPTY", None, None,
            StringType(),
            ["Laptop", "", "   ", None],
            [True, False, False, False],
        ),
        (
            "Price", "COMPARISON", "GT", "0",
            DoubleType(),
            [10.0, 0.0, -1.0, None],
            [True, False, False, False],
        ),
        (
            "ProductName", "REGEX", None, "^[A-Z]+$",
            StringType(),
            ["ABC", "abc", "", None],
            [True, False, False, False],
        ),
        (
            "Price", "NOT_NAN", None, None,
            DoubleType(),
            [10.0, float("nan"), None],
            [True, False, False],
        ),
        (
            "Price", "IS_FINITE", None, None,
            DoubleType(),
            [
                10.0,
                float("inf"),
                float("-inf"),
                float("nan"),
                None,
            ],
            [True, False, False, False, False],
        ),
        (
            "Price", "BETWEEN", None, "[1, 100]",
            DoubleType(),
            [1.0, 100.0, 0.0, 101.0, None],
            [True, True, False, False, False],
        ),
        (
            "Category", "IN_SET", None,
            '["Home", "Books"]',
            StringType(),
            ["Home", "Books", "Other", None],
            [True, True, False, False],
        ),
        (
            "Category", "NOT_IN_SET", None,
            '["Unknown"]',
            StringType(),
            ["Home", "Unknown", None],
            [True, False, False],
        ),
        (
            "ProductName", "MIN_LENGTH", None, "2",
            StringType(),
            ["AB", "A", "", None],
            [True, False, False, False],
        ),
        (
            "ProductName", "MAX_LENGTH", None, "3",
            StringType(),
            ["ABC", "ABCD", "", None],
            [True, False, True, False],
        ),
        (
            "UpdatedAt", "DATE_RANGE", None,
            '["2026-01-01T00:00:00Z",'
            '"2026-12-31T23:59:59Z"]',
            TimestampType(),
            [
                REFERENCE_TIME,
                datetime(
                    2027, 1, 1,
                    tzinfo=timezone.utc,
                ),
                None,
            ],
            [True, False, False],
        ),
        (
            "UpdatedAt", "NOT_FUTURE", None, None,
            TimestampType(),
            [
                REFERENCE_TIME,
                datetime(
                    2026, 12, 17,
                    tzinfo=timezone.utc,
                ),
                None,
            ],
            [True, False, False],
        ),
    ],
)
def test_supported_rule_expressions(
    dq_spark,
    column_name,
    rule_type,
    operator,
    value,
    data_type,
    inputs,
    expected,
):
    rule = make_rule(
        column_name=column_name,
        rule_type=rule_type,
        operator=operator,
        rule_value=value,
    )

    schema = StructType(
        [
            StructField("row_id", IntegerType(), False),
            StructField(column_name, data_type, True),
        ]
    )

    df = dq_spark.createDataFrame(
        list(enumerate(inputs)),
        schema=schema,
    )

    expression = build_rule_expression(
        rule,
        REFERENCE_TIME,
    )

    actual = [
        row.passed
        for row in (
            df.select(
                "row_id",
                expression.alias("passed"),
            )
            .orderBy("row_id")
            .collect()
        )
    ]

    assert actual == expected


@pytest.mark.parametrize(
    "operator,expected",
    [
        ("GT", [False, False, True]),
        ("GTE", [False, True, True]),
        ("LT", [True, False, False]),
        ("LTE", [True, True, False]),
        ("EQ", [False, True, False]),
        ("NE", [True, False, True]),
    ],
)
def test_comparison_operators(
    dq_spark,
    operator,
    expected,
):
    rule = make_rule(
        operator=operator,
        rule_value="10",
    )

    df = dq_spark.createDataFrame(
        [(5.0,), (10.0,), (15.0,)],
        ["Price"],
    )

    expression = build_rule_expression(
        rule,
        REFERENCE_TIME,
    )

    actual = [
        row.passed
        for row in (
            df.orderBy("Price")
            .select(expression.alias("passed"))
            .collect()
        )
    ]

    assert actual == expected


def test_email_validation(dq_spark):
    rule = next(
        rule
        for rule in baseline_rules("customers")
        if rule.rule_id == "CUS_011"
    )

    df = dq_spark.createDataFrame(
        [
            (1, "customer@example.com"),
            (2, "invalid-email"),
            (3, "customer@example"),
            (4, "customer name@example.com"),
            (5, None),
        ],
        "row_id INT, Email STRING",
    )

    expression = build_rule_expression(
        rule,
        REFERENCE_TIME,
    )

    actual = [
        row.passed
        for row in (
            df.select(
                "row_id",
                expression.alias("passed"),
            )
            .orderBy("row_id")
            .collect()
        )
    ]

    assert actual == [
        True, False, False, False, False
    ]


def test_date_not_future(dq_spark):
    rule = make_rule(
        dataset_name="sales",
        column_name="SaleDate",
        rule_type="NOT_FUTURE",
        operator=None,
        rule_value=None,
    )

    schema = StructType(
        [
            StructField("row_id", IntegerType(), False),
            StructField("SaleDate", DateType(), True),
        ]
    )

    df = dq_spark.createDataFrame(
        [
            (1, date(2026, 12, 15)),
            (2, date(2026, 12, 16)),
            (3, date(2026, 12, 17)),
            (4, None),
        ],
        schema=schema,
    )

    expression = build_rule_expression(
        rule,
        REFERENCE_TIME,
    )

    actual = [
        row.passed
        for row in (
            df.select(
                "row_id",
                expression.alias("passed"),
            )
            .orderBy("row_id")
            .collect()
        )
    ]

    assert actual == [True, True, False, False]


# =====================================================
# Record-level evaluation
# =====================================================


def test_product_record_validation(dq_spark):
    df = product_data(dq_spark)

    evaluated = evaluate_rules(
        df,
        make_snapshot(),
    )

    valid = valid_records(evaluated)
    invalid = invalid_records(evaluated)

    assert valid.count() == 1
    assert invalid.count() == 6

    assert valid.first().ProductID == 1

    assert valid.columns == df.columns


def test_multiple_rule_failures(dq_spark):
    evaluated = evaluate_rules(
        product_data(dq_spark),
        make_snapshot(),
    )

    row = evaluated.filter(
        "ProductID = 3"
    ).first()

    failed_ids = {
        rule.rule_id
        for rule in row["_dq_failed_rules"]
    }

    assert row["_dq_is_valid"] is False

    assert row["_dq_failed_rule_count"] == 4

    assert failed_ids == {
        "PRD_004",
        "PRD_009",
        "PRD_010",
        "PRD_011",
    }


def test_nan_and_infinity_rejected(dq_spark):
    evaluated = evaluate_rules(
        product_data(dq_spark),
        make_snapshot(),
    )

    rows = (
        evaluated.filter(
            "ProductID IN (4, 5, 7)"
        )
        .collect()
    )

    assert len(rows) == 3

    assert all(
        not row["_dq_is_valid"]
        for row in rows
    )


def test_missing_input_column(dq_spark):
    df = product_data(dq_spark).drop("Price")

    with pytest.raises(
        ValueError,
        match="Missing DQ input column",
    ):
        evaluate_rules(df, make_snapshot())


def test_incompatible_input_datatype(dq_spark):
    df = product_data(dq_spark).selectExpr(
        "ProductID",
        "ProductName",
        "Category",
        "CAST(Price AS STRING) AS Price",
        "UpdatedAt",
        "BatchID",
    )

    with pytest.raises(
        ValueError,
        match="Incompatible DQ input datatype",
    ):
        evaluate_rules(df, make_snapshot())


def test_reserved_column_collision(dq_spark):
    df = product_data(dq_spark).selectExpr(
        "*",
        "true AS _dq_is_valid",
    )

    with pytest.raises(
        ValueError,
        match="Reserved DQ columns",
    ):
        evaluate_rules(df, make_snapshot())


# =====================================================
# Rule-level metrics
# =====================================================


def test_rule_metrics_counts(dq_spark):
    snapshot = make_snapshot()

    evaluated = evaluate_rules(
        product_data(dq_spark),
        snapshot,
    )

    metrics = calculate_rule_metrics(
        evaluated,
        snapshot,
        "run-001",
    )

    rows = {
        row.rule_id: row
        for row in metrics.collect()
    }

    assert len(rows) == 11

    assert all(
        row.evaluated_count == 7
        for row in rows.values()
    )

    assert rows["PRD_004"].failed_count == 1
    assert rows["PRD_007"].failed_count == 1
    assert rows["PRD_010"].failed_count == 2
    assert rows["PRD_011"].failed_count == 4

    assert all(
        row.passed_count + row.failed_count
        == row.evaluated_count
        for row in rows.values()
    )


def test_rule_metrics_empty_dataset(dq_spark):
    df = dq_spark.createDataFrame(
        [],
        schema=typed_schema("products"),
    )

    snapshot = make_snapshot()

    evaluated = evaluate_rules(
        df,
        snapshot,
    )

    metrics = calculate_rule_metrics(
        evaluated,
        snapshot,
        "run-empty",
    )

    rows = metrics.collect()

    assert len(rows) == 11

    assert all(
        row.evaluated_count == 0
        and row.passed_count == 0
        and row.failed_count == 0
        for row in rows
    )


def test_metric_identity_stable_across_job_runs(
    dq_spark,
):
    snapshot = make_snapshot()

    evaluated = evaluate_rules(
        product_data(dq_spark),
        snapshot,
    )

    first = calculate_rule_metrics(
        evaluated,
        snapshot,
        "run-001",
    )

    second = calculate_rule_metrics(
        evaluated,
        snapshot,
        "run-002",
    )

    first_ids = {
        row.result_id
        for row in first.collect()
    }

    second_ids = {
        row.result_id
        for row in second.collect()
    }

    assert first_ids == second_ids


def test_rule_metrics_reject_empty_run_id(
    dq_spark,
):
    snapshot = make_snapshot()

    evaluated = evaluate_rules(
        product_data(dq_spark),
        snapshot,
    )

    with pytest.raises(
        ValueError,
        match="DQ run_id must not be empty",
    ):
        calculate_rule_metrics(
            evaluated,
            snapshot,
            "",
        )