"""Metadata-driven data quality validation for incremental retail data."""

import hashlib
import json
import math
import re

from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from functools import reduce
from operator import and_
from typing import Optional

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    NumericType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.config import Config
from src.migrations import DQ_BASELINE_RULES
from src.sample import SCHEMAS


SUPPORTED_CATALOGS = {
    "retail_sales_v2_dev",
    "retail_sales_v2_prod",
}

SUPPORTED_RULE_TYPES = {
    "NOT_NULL",
    "NOT_EMPTY",
    "COMPARISON",
    "REGEX",
    "NOT_NAN",
    "IS_FINITE",
    "BETWEEN",
    "IN_SET",
    "NOT_IN_SET",
    "MIN_LENGTH",
    "MAX_LENGTH",
    "DATE_RANGE",
    "NOT_FUTURE",
}

COMPARISON_OPERATORS = {
    "GT",
    "GTE",
    "LT",
    "LTE",
    "EQ",
    "NE",
}

VALUE_FREE_RULES = {
    "NOT_NULL",
    "NOT_EMPTY",
    "NOT_NAN",
    "IS_FINITE",
    "NOT_FUTURE",
}

INTERNAL_COLUMNS = {
    "_dq_is_valid",
    "_dq_failed_rules",
    "_dq_failed_rule_count",
}


@dataclass(frozen=True)
class DQRule:
    """Immutable versioned data quality rule."""

    rule_id: str
    rule_version: int
    dataset_name: str
    column_name: str
    rule_type: str
    operator: Optional[str]
    rule_value: Optional[str]


@dataclass(frozen=True)
class RuleSnapshot:
    """Persisted rule configuration for a streaming microbatch."""

    snapshot_id: str
    query_id: str
    micro_batch_id: int
    dataset_name: str
    rules: tuple[DQRule, ...]
    rules_checksum: str
    created_at: datetime


SNAPSHOT_SCHEMA = StructType(
    [
        StructField("snapshot_id", StringType(), False),
        StructField("query_id", StringType(), False),
        StructField("micro_batch_id", LongType(), False),
        StructField("dataset_name", StringType(), False),
        StructField("rules_json", StringType(), False),
        StructField("rules_checksum", StringType(), False),
        StructField("created_at", TimestampType(), False),
    ]
)

METRICS_SCHEMA = StructType(
    [
        StructField("result_id", StringType(), False),
        StructField("run_id", StringType(), False),
        StructField("query_id", StringType(), False),
        StructField("micro_batch_id", LongType(), False),
        StructField("dataset_name", StringType(), False),
        StructField("rule_id", StringType(), False),
        StructField("rule_version", IntegerType(), False),
        StructField("evaluated_count", LongType(), False),
        StructField("passed_count", LongType(), False),
        StructField("failed_count", LongType(), False),
        StructField("executed_at", TimestampType(), False),
    ]
)


# =====================================================
# Environment and identity utilities
# =====================================================


def validate_environment(cfg: Config) -> None:
    """Prevent execution against unrelated project catalogs."""

    if cfg.catalog not in SUPPORTED_CATALOGS:
        raise ValueError(
            f"Unsupported DQ catalog: {cfg.catalog}"
        )


def validate_dataset(dataset_name: str) -> None:
    """Validate the dataset against supported retail schemas."""

    if dataset_name not in SCHEMAS:
        raise ValueError(
            f"Unsupported DQ dataset: {dataset_name}"
        )


def metadata_table(cfg: Config, name: str) -> str:
    """Resolve an environment-specific metadata table."""

    validate_environment(cfg)

    if name not in {
        "dq_rules",
        "dq_batch_rules",
        "dq_rule_results",
    }:
        raise ValueError(
            f"Unsupported DQ metadata table: {name}"
        )

    return f"{cfg.catalog}.metadata.{name}"


def dataset_columns(dataset_name: str) -> dict:
    """Return the supported typed business and event columns."""

    validate_dataset(dataset_name)

    columns = {
        field.name: field.dataType
        for field in SCHEMAS[dataset_name].fields
    }

    columns["UpdatedAt"] = TimestampType()
    columns["BatchID"] = LongType()

    return columns


def utc_now() -> datetime:
    """Return a timezone-aware UTC timestamp."""

    return datetime.now(timezone.utc)


def canonical_json(value) -> str:
    """Produce deterministic JSON for identity and checksum generation."""

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def sha256(value: str) -> str:
    """Generate a deterministic SHA-256 checksum."""

    return hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()


def validate_batch_identity(
    query_id: str,
    micro_batch_id: int,
    dataset_name: str,
) -> None:
    """Validate stable streaming microbatch identity."""

    validate_dataset(dataset_name)

    if not isinstance(query_id, str) or not query_id.strip():
        raise ValueError("DQ query_id must not be empty")

    if (
        isinstance(micro_batch_id, bool)
        or not isinstance(micro_batch_id, int)
        or micro_batch_id < 0
        or micro_batch_id > 2**63 - 1
    ):
        raise ValueError("Invalid DQ micro_batch_id")


def snapshot_identity(
    query_id: str,
    micro_batch_id: int,
    dataset_name: str,
) -> str:
    """Generate a stable identity independent of job run ID."""

    validate_batch_identity(
        query_id,
        micro_batch_id,
        dataset_name,
    )

    return sha256(
        canonical_json(
            [
                query_id,
                micro_batch_id,
                dataset_name,
            ]
        )
    )


def metric_identity(
    snapshot: RuleSnapshot,
    rule: DQRule,
) -> str:
    """Generate a stable rule result identity."""

    return sha256(
        canonical_json(
            [
                snapshot.query_id,
                snapshot.micro_batch_id,
                snapshot.dataset_name,
                rule.rule_id,
                rule.rule_version,
            ]
        )
    )


# =====================================================
# Typed rule parameter handling
# =====================================================


def parse_value(value, data_type):
    """Convert metadata values into compatible Python literals."""

    if value is None:
        raise ValueError("DQ rule value must not be null")

    if isinstance(data_type, StringType):
        if not isinstance(value, str):
            raise ValueError("Expected a string rule value")

        return value

    if isinstance(data_type, (IntegerType, LongType)):
        if isinstance(value, bool):
            raise ValueError("Boolean is not an integer rule value")

        if not isinstance(value, (str, int)):
            raise ValueError("Expected an integer rule value")

        text = str(value)

        if not re.fullmatch(r"[+-]?\d+", text):
            raise ValueError("Expected an integer rule value")

        parsed = int(text)

        bits = 32 if isinstance(data_type, IntegerType) else 64

        if not -(2 ** (bits - 1)) <= parsed < 2 ** (bits - 1):
            raise ValueError("Integer rule value is out of range")

        return parsed

    if isinstance(data_type, (DoubleType, FloatType)):
        if isinstance(value, bool):
            raise ValueError("Boolean is not a numeric rule value")

        parsed = float(value)

        if not math.isfinite(parsed):
            raise ValueError("Numeric rule value must be finite")

        return parsed

    if isinstance(data_type, DateType):
        if not isinstance(value, str):
            raise ValueError("Expected an ISO date rule value")

        return date.fromisoformat(value)

    if isinstance(data_type, TimestampType):
        if not isinstance(value, str):
            raise ValueError("Expected an ISO timestamp rule value")

        parsed = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            raise ValueError(
                "Timestamp rule value requires a timezone"
            )

        return parsed.astimezone(timezone.utc)

    raise ValueError(
        f"Unsupported DQ parameter type: {data_type.simpleString()}"
    )


def parse_json_values(value: str) -> list:
    """Parse structured list and range parameters."""

    if value is None:
        raise ValueError("Missing JSON rule value")

    parsed = json.loads(value)

    if not isinstance(parsed, list) or not parsed:
        raise ValueError(
            "DQ rule value must be a non-empty JSON array"
        )

    return parsed


def parse_length(value: str) -> int:
    """Parse a non-negative string length constraint."""

    if value is None or not re.fullmatch(r"\d+", value):
        raise ValueError("Invalid string length rule value")

    parsed = int(value)

    if parsed > 2**31 - 1:
        raise ValueError("String length rule value is out of range")

    return parsed


# =====================================================
# Rule configuration validation
# =====================================================


def validate_rule(rule: DQRule) -> None:
    """Validate an individual metadata-driven rule."""

    validate_dataset(rule.dataset_name)

    if not isinstance(rule.rule_id, str) or not re.fullmatch(
        r"[A-Za-z][A-Za-z0-9_]{0,127}",
        rule.rule_id,
    ):
        raise ValueError("Invalid DQ rule identity")

    if (
        isinstance(rule.rule_version, bool)
        or not isinstance(rule.rule_version, int)
        or not 1 <= rule.rule_version <= 2**31 - 1
    ):
        raise ValueError(
            f"Invalid DQ rule version: {rule.rule_id}"
        )

    columns = dataset_columns(rule.dataset_name)

    if rule.column_name not in columns:
        raise ValueError(
            f"Unknown DQ column: {rule.column_name}"
        )

    if rule.rule_type not in SUPPORTED_RULE_TYPES:
        raise ValueError(
            f"Unsupported DQ rule type: {rule.rule_type}"
        )

    data_type = columns[rule.column_name]

    if rule.rule_type != "COMPARISON" and rule.operator is not None:
        raise ValueError(
            f"Unexpected operator: {rule.rule_id}"
        )

    if rule.rule_type in VALUE_FREE_RULES:
        if rule.rule_value is not None:
            raise ValueError(
                f"Unexpected rule value: {rule.rule_id}"
            )

    elif not isinstance(rule.rule_value, str):
        raise ValueError(
            f"Missing or invalid rule value: {rule.rule_id}"
        )

    if rule.rule_type in {
        "NOT_EMPTY",
        "REGEX",
        "MIN_LENGTH",
        "MAX_LENGTH",
    }:
        if not isinstance(data_type, StringType):
            raise ValueError(
                f"String rule requires string column: {rule.rule_id}"
            )

    if rule.rule_type in {"NOT_NAN", "IS_FINITE"}:
        if not isinstance(data_type, (DoubleType, FloatType)):
            raise ValueError(
                f"Floating-point rule requires numeric column: "
                f"{rule.rule_id}"
            )

    if rule.rule_type in {"DATE_RANGE", "NOT_FUTURE"}:
        if not isinstance(data_type, (DateType, TimestampType)):
            raise ValueError(
                f"Temporal rule requires date or timestamp: "
                f"{rule.rule_id}"
            )

    if rule.rule_type == "COMPARISON":
        if rule.operator not in COMPARISON_OPERATORS:
            raise ValueError(
                f"Unsupported comparison operator: {rule.operator}"
            )

        if not isinstance(
            data_type,
            (NumericType, DateType, TimestampType),
        ):
            raise ValueError(
                f"Unsupported comparison datatype: {rule.rule_id}"
            )

        parse_value(rule.rule_value, data_type)

    elif rule.rule_type == "REGEX":
        if not rule.rule_value:
            raise ValueError("Regex pattern must not be empty")

        re.compile(rule.rule_value)

    elif rule.rule_type in {"BETWEEN", "DATE_RANGE"}:
        if rule.rule_type == "BETWEEN" and not isinstance(
            data_type,
            (NumericType, DateType, TimestampType),
        ):
            raise ValueError(
                f"Unsupported range datatype: {rule.rule_id}"
            )

        values = parse_json_values(rule.rule_value)

        if len(values) != 2:
            raise ValueError(
                "Range rule requires exactly two values"
            )

        lower, upper = [
            parse_value(value, data_type)
            for value in values
        ]

        if lower > upper:
            raise ValueError(
                "Range lower bound exceeds upper bound"
            )

    elif rule.rule_type in {"IN_SET", "NOT_IN_SET"}:
        values = parse_json_values(rule.rule_value)

        for value in values:
            parse_value(value, data_type)

    elif rule.rule_type in {"MIN_LENGTH", "MAX_LENGTH"}:
        parse_length(rule.rule_value)


def validate_rules(
    dataset_name: str,
    rules: tuple[DQRule, ...],
) -> None:
    """Validate rule uniqueness, compatibility and baseline coverage."""

    validate_dataset(dataset_name)

    if not rules:
        raise ValueError(
            f"No active DQ rules for dataset: {dataset_name}"
        )

    seen = set()

    for rule in rules:
        if rule.dataset_name != dataset_name:
            raise ValueError(
                f"DQ rule dataset mismatch: {rule.rule_id}"
            )

        validate_rule(rule)

        if rule.rule_id in seen:
            raise ValueError(
                f"Multiple active DQ rules: {rule.rule_id}"
            )

        seen.add(rule.rule_id)

    required = {
        rule_id
        for rule_id, definition in DQ_BASELINE_RULES.items()
        if definition[0] == dataset_name
    }

    missing = required - seen

    if missing:
        raise ValueError(
            f"Missing required DQ rules: {sorted(missing)}"
        )


# =====================================================
# Active rule metadata loading
# =====================================================


def load_active_rules(
    spark: SparkSession,
    cfg: Config,
    dataset_name: str,
) -> tuple[DQRule, ...]:
    """Load and validate active rules for a dataset."""

    validate_dataset(dataset_name)

    table_name = metadata_table(cfg, "dq_rules")

    if not spark.catalog.tableExists(table_name):
        raise RuntimeError(
            f"Missing DQ metadata table: {table_name}"
        )

    rows = (
        spark.table(table_name)
        .filter(
            (F.col("dataset_name") == dataset_name)
            & (F.col("is_active") == F.lit(True))
        )
        .select(
            "rule_id",
            "rule_version",
            "dataset_name",
            "column_name",
            "rule_type",
            "operator",
            "rule_value",
        )
        .orderBy("rule_id", "rule_version")
        .collect()
    )

    rules = tuple(
        DQRule(
            rule_id=row.rule_id,
            rule_version=row.rule_version,
            dataset_name=row.dataset_name,
            column_name=row.column_name,
            rule_type=row.rule_type,
            operator=row.operator,
            rule_value=row.rule_value,
        )
        for row in rows
    )

    validate_rules(dataset_name, rules)

    return rules


# =====================================================
# Rule serialization and snapshot persistence
# =====================================================


def serialize_rules(rules: tuple[DQRule, ...]) -> str:
    """Serialize complete rule definitions deterministically."""

    ordered = sorted(
        rules,
        key=lambda rule: (
            rule.rule_id,
            rule.rule_version,
        ),
    )

    return canonical_json(
        [asdict(rule) for rule in ordered]
    )


def deserialize_rules(
    rules_json: str,
) -> tuple[DQRule, ...]:
    """Restore complete rule definitions from a snapshot."""

    values = json.loads(rules_json)

    if not isinstance(values, list):
        raise ValueError("Invalid DQ rule snapshot")

    return tuple(
        DQRule(**value)
        for value in values
    )


def read_rule_snapshot(
    spark: SparkSession,
    cfg: Config,
    query_id: str,
    micro_batch_id: int,
    dataset_name: str,
) -> Optional[RuleSnapshot]:
    """Retrieve an existing snapshot for a streaming microbatch."""

    identity = snapshot_identity(
        query_id,
        micro_batch_id,
        dataset_name,
    )

    table_name = metadata_table(cfg, "dq_batch_rules")

    if not spark.catalog.tableExists(table_name):
        raise RuntimeError(
            f"Missing DQ snapshot table: {table_name}"
        )

    rows = (
        spark.table(table_name)
        .filter(F.col("snapshot_id") == identity)
        .limit(2)
        .collect()
    )

    if not rows:
        return None

    if len(rows) != 1:
        raise RuntimeError(
            f"Duplicate DQ snapshots: {identity}"
        )

    row = rows[0]

    if (
        row.query_id != query_id
        or row.micro_batch_id != micro_batch_id
        or row.dataset_name != dataset_name
    ):
        raise RuntimeError(
            "DQ snapshot identity mismatch"
        )

    if sha256(row.rules_json) != row.rules_checksum:
        raise RuntimeError(
            "DQ snapshot checksum mismatch"
        )

    rules = deserialize_rules(row.rules_json)

    validate_rules(dataset_name, rules)

    created_at = row.created_at

    if created_at.tzinfo is None:
        created_at = created_at.replace(
            tzinfo=timezone.utc
        )

    return RuleSnapshot(
        snapshot_id=identity,
        query_id=query_id,
        micro_batch_id=micro_batch_id,
        dataset_name=dataset_name,
        rules=rules,
        rules_checksum=row.rules_checksum,
        created_at=created_at,
    )


def get_or_create_rule_snapshot(
    spark: SparkSession,
    cfg: Config,
    query_id: str,
    micro_batch_id: int,
    dataset_name: str,
) -> RuleSnapshot:
    """Persist rules before business processing and reuse them on retry."""

    existing = read_rule_snapshot(
        spark,
        cfg,
        query_id,
        micro_batch_id,
        dataset_name,
    )

    if existing is not None:
        return existing

    rules = load_active_rules(
        spark,
        cfg,
        dataset_name,
    )

    rules_json = serialize_rules(rules)

    identity = snapshot_identity(
        query_id,
        micro_batch_id,
        dataset_name,
    )

    source = spark.createDataFrame(
        [
            (
                identity,
                query_id,
                micro_batch_id,
                dataset_name,
                rules_json,
                sha256(rules_json),
                utc_now(),
            )
        ],
        schema=SNAPSHOT_SCHEMA,
    )

    target = DeltaTable.forName(
        spark,
        metadata_table(cfg, "dq_batch_rules"),
    )

    (
        target.alias("target")
        .merge(
            source.alias("source"),
            "target.snapshot_id = source.snapshot_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    persisted = read_rule_snapshot(
        spark,
        cfg,
        query_id,
        micro_batch_id,
        dataset_name,
    )

    if persisted is None:
        raise RuntimeError(
            "DQ snapshot persistence verification failed"
        )

    return persisted


# =====================================================
# Dynamic Spark expression builder
# =====================================================


def build_rule_expression(
    rule: DQRule,
    evaluation_time: datetime,
):
    """Compile an allowlisted rule into a native Spark expression."""

    validate_rule(rule)

    column = F.col(rule.column_name)

    data_type = dataset_columns(
        rule.dataset_name
    )[rule.column_name]

    rule_type = rule.rule_type

    if rule_type == "NOT_NULL":
        expression = column.isNotNull()

    elif rule_type == "NOT_EMPTY":
        expression = F.length(F.trim(column)) > 0

    elif rule_type == "COMPARISON":
        value = F.lit(
            parse_value(
                rule.rule_value,
                data_type,
            )
        )

        if rule.operator == "GT":
            expression = column > value

        elif rule.operator == "GTE":
            expression = column >= value

        elif rule.operator == "LT":
            expression = column < value

        elif rule.operator == "LTE":
            expression = column <= value

        elif rule.operator == "EQ":
            expression = column == value

        elif rule.operator == "NE":
            expression = column != value

        else:
            raise ValueError(
                f"Unsupported operator: {rule.operator}"
            )

    elif rule_type == "REGEX":
        expression = column.rlike(rule.rule_value)

    elif rule_type == "NOT_NAN":
        expression = ~F.isnan(column)

    elif rule_type == "IS_FINITE":
        expression = (
            ~F.isnan(column)
            & (column > F.lit(float("-inf")))
            & (column < F.lit(float("inf")))
        )

    elif rule_type in {"BETWEEN", "DATE_RANGE"}:
        lower, upper = [
            parse_value(value, data_type)
            for value in parse_json_values(
                rule.rule_value
            )
        ]

        expression = column.between(
            F.lit(lower),
            F.lit(upper),
        )

    elif rule_type in {"IN_SET", "NOT_IN_SET"}:
        values = [
            parse_value(value, data_type)
            for value in parse_json_values(
                rule.rule_value
            )
        ]

        expression = column.isin(*values)

        if rule_type == "NOT_IN_SET":
            expression = ~expression

    elif rule_type == "MIN_LENGTH":
        expression = (
            F.length(column)
            >= parse_length(rule.rule_value)
        )

    elif rule_type == "MAX_LENGTH":
        expression = (
            F.length(column)
            <= parse_length(rule.rule_value)
        )

    elif rule_type == "NOT_FUTURE":
        if evaluation_time.tzinfo is None:
            raise ValueError(
                "DQ evaluation timestamp requires a timezone"
            )

        evaluation_time = evaluation_time.astimezone(
            timezone.utc
        )

        reference = (
            evaluation_time.date()
            if isinstance(data_type, DateType)
            else evaluation_time
        )

        expression = column <= F.lit(reference)

    else:
        raise ValueError(
            f"Unsupported DQ rule type: {rule_type}"
        )

    return F.coalesce(
        column.isNotNull() & expression,
        F.lit(False),
    )


# =====================================================
# Record-level data quality evaluation
# =====================================================


def validate_input_schema(
    df: DataFrame,
    dataset_name: str,
    rules: tuple[DQRule, ...],
) -> None:
    """Validate required input columns and their datatypes."""

    expected = dataset_columns(dataset_name)

    actual = {
        field.name: field.dataType
        for field in df.schema.fields
    }

    collisions = INTERNAL_COLUMNS.intersection(actual)

    if collisions:
        raise ValueError(
            f"Reserved DQ columns already exist: {sorted(collisions)}"
        )

    for rule in rules:
        column = rule.column_name

        if column not in actual:
            raise ValueError(
                f"Missing DQ input column: {column}"
            )

        if actual[column] != expected[column]:
            raise ValueError(
                f"Incompatible DQ input datatype: {column}"
            )


def evaluate_rules(
    df: DataFrame,
    snapshot: RuleSnapshot,
) -> DataFrame:
    """Evaluate all rules and identify every failed rule per record."""

    validate_rules(
        snapshot.dataset_name,
        snapshot.rules,
    )

    validate_input_schema(
        df,
        snapshot.dataset_name,
        snapshot.rules,
    )

    expressions = [
        (
            rule,
            build_rule_expression(
                rule,
                snapshot.created_at,
            ),
        )
        for rule in snapshot.rules
    ]

    failed_rules = F.array(
        *[
            F.when(
                ~expression,
                F.struct(
                    F.lit(rule.rule_id).alias("rule_id"),
                    F.lit(rule.rule_version).alias("rule_version"),
                ),
            )
            for rule, expression in expressions
        ]
    )

    return (
        df.withColumn(
            "_dq_failed_rules",
            F.filter(
                failed_rules,
                lambda rule: rule.isNotNull(),
            ),
        )
        .withColumn(
            "_dq_failed_rule_count",
            F.size(F.col("_dq_failed_rules")),
        )
        .withColumn(
            "_dq_is_valid",
            reduce(
                and_,
                [
                    expression
                    for _, expression in expressions
                ],
            ),
        )
    )


def valid_records(evaluated: DataFrame) -> DataFrame:
    """Return valid business records without internal DQ columns."""

    return (
        evaluated.filter(F.col("_dq_is_valid"))
        .drop(*sorted(INTERNAL_COLUMNS))
    )


def invalid_records(evaluated: DataFrame) -> DataFrame:
    """Return invalid records with rule failure details."""

    return evaluated.filter(
        ~F.col("_dq_is_valid")
    )


# =====================================================
# Rule-level data quality metrics
# =====================================================


def calculate_rule_metrics(
    evaluated: DataFrame,
    snapshot: RuleSnapshot,
    run_id: str,
) -> DataFrame:
    """Calculate all rule metrics in a combined Spark aggregation."""

    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("DQ run_id must not be empty")

    validate_rules(
        snapshot.dataset_name,
        snapshot.rules,
    )

    aggregations = [
        F.count(F.lit(1)).alias("evaluated_count")
    ]

    for index, rule in enumerate(snapshot.rules):
        failed = F.exists(
            F.col("_dq_failed_rules"),
            lambda failure: (
                (failure["rule_id"] == F.lit(rule.rule_id))
                & (
                    failure["rule_version"]
                    == F.lit(rule.rule_version)
                )
            ),
        )

        aggregations.append(
            F.coalesce(
                F.sum(
                    F.when(failed, 1).otherwise(0)
                ),
                F.lit(0),
            )
            .cast("long")
            .alias(f"failed_{index}")
        )

    counts = evaluated.agg(
        *aggregations
    ).first()

    evaluated_count = int(
        counts["evaluated_count"]
    )

    executed_at = utc_now()

    rows = []

    for index, rule in enumerate(snapshot.rules):
        failed_count = int(
            counts[f"failed_{index}"]
        )

        passed_count = (
            evaluated_count - failed_count
        )

        rows.append(
            (
                metric_identity(snapshot, rule),
                run_id,
                snapshot.query_id,
                snapshot.micro_batch_id,
                snapshot.dataset_name,
                rule.rule_id,
                rule.rule_version,
                evaluated_count,
                passed_count,
                failed_count,
                executed_at,
            )
        )

    return evaluated.sparkSession.createDataFrame(
        rows,
        schema=METRICS_SCHEMA,
    )


def persist_rule_metrics(
    spark: SparkSession,
    cfg: Config,
    metrics: DataFrame,
) -> None:
    """Persist rule metrics without duplicate results on retry."""

    table_name = metadata_table(
        cfg,
        "dq_rule_results",
    )

    if not spark.catalog.tableExists(table_name):
        raise RuntimeError(
            f"Missing DQ metrics table: {table_name}"
        )

    target = DeltaTable.forName(
        spark,
        table_name,
    )

    (
        target.alias("target")
        .merge(
            metrics.alias("source"),
            "target.result_id = source.result_id",
        )
        .whenMatchedUpdate(
            set={
                "run_id": "source.run_id",
                "evaluated_count": "source.evaluated_count",
                "passed_count": "source.passed_count",
                "failed_count": "source.failed_count",
                "executed_at": "source.executed_at",
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )