# Databricks notebook source
"""Read-only regression verification for metadata-driven DQ."""

import json

from collections import defaultdict

from pyspark.sql import functions as F

# COMMAND ----------

CATALOG = "retail_sales_v2_dev"
RUN_ID = "672936858769125"
PUBLISH_ID = "dq_regression_001"

TEST_CASES = {
    "customers": {
        "key": "CustomerID",
        "start_id": 10100,
        "bronze": 6,
        "events": 2,
        "invalid": 3,
        "rescued": 0,
        "evaluated": 5,
        "rules": 11,
        "failures": {
            "CUS_003": 1,
            "CUS_008": 1,
            "CUS_009": 1,
            "CUS_011": 1,
        },
    },
    "products": {
        "key": "ProductID",
        "start_id": 10050,
        "bronze": 5,
        "events": 1,
        "invalid": 3,
        "rescued": 0,
        "evaluated": 4,
        "rules": 11,
        "failures": {
            "PRD_004": 1,
            "PRD_009": 3,
            "PRD_010": 1,
            "PRD_011": 1,
        },
    },
    "sales": {
        "key": "SaleID",
        "start_id": 11000,
        "bronze": 5,
        "events": 1,
        "invalid": 2,
        "rescued": 1,
        "evaluated": 3,
        "rules": 10,
        "failures": {
            "SAL_010": 2,
        },
    },
}

spark.conf.set("spark.sql.session.timeZone", "UTC")

results = []


def read_table(schema, name):
    return spark.table(f"{CATALOG}.{schema}.{name}")


def check(name, actual, expected):
    passed = actual == expected

    results.append(
        {
            "check": name,
            "expected": str(expected),
            "actual": str(actual),
            "status": "PASS" if passed else "FAIL",
        }
    )

    print(
        f"{'PASS' if passed else 'FAIL'} | "
        f"{name} | expected={expected} | actual={actual}"
    )


def test_records(df, case):
    return df.filter(
        F.col(case["key"]).between(
            case["start_id"],
            case["start_id"] + 3,
        )
    )

# COMMAND ----------

# 1. Bronze, event ledger and quarantine validation.

for name, case in TEST_CASES.items():
    bronze = read_table("raw", f"{name}_bronze").filter(
        F.col("_source_file").contains(
            f"/{PUBLISH_ID}/"
        )
    )

    check(
        f"{name}: Bronze records",
        bronze.count(),
        case["bronze"],
    )

    events = test_records(
        read_table("raw", f"{name}_events"),
        case,
    )

    check(
        f"{name}: accepted unique events",
        events.count(),
        case["events"],
    )

    rejected = test_records(
        read_table(
            "quarantine",
            f"{name}_invalid_autoloader",
        ),
        case,
    )

    rejection_counts = {
        row["_reason"]: row["count"]
        for row in rejected.groupBy("_reason").count().collect()
    }

    check(
        f"{name}: invalid payloads",
        rejection_counts.get("INVALID_PAYLOAD", 0),
        case["invalid"],
    )

    check(
        f"{name}: rescued records",
        rejection_counts.get("RESCUED_DATA", 0),
        case["rescued"],
    )

    check(
        f"{name}: total rejected records",
        sum(rejection_counts.values()),
        case["invalid"] + case["rescued"],
    )


# COMMAND ----------

# 2. Persisted DQ rule metrics.

metrics = (
    read_table("metadata", "dq_rule_results")
    .filter(F.col("run_id") == RUN_ID)
    .collect()
)

metrics_by_dataset = defaultdict(list)
metrics_by_batch = defaultdict(list)

for row in metrics:
    metrics_by_dataset[row.dataset_name].append(row)

    batch_key = (
        row.query_id,
        row.micro_batch_id,
        row.dataset_name,
    )

    metrics_by_batch[batch_key].append(row)

check(
    "DQ result IDs unique within regression run",
    len({row.result_id for row in metrics}),
    len(metrics),
)

for name, case in TEST_CASES.items():
    rows = metrics_by_dataset[name]

    rule_ids = {row.rule_id for row in rows}

    check(
        f"{name}: distinct DQ rules",
        len(rule_ids),
        case["rules"],
    )

    rule_failures = defaultdict(int)
    evaluated_by_rule = defaultdict(int)

    for row in rows:
        rule_failures[row.rule_id] += row.failed_count
        evaluated_by_rule[row.rule_id] += row.evaluated_count

    actual_failures = {
        rule_id: count
        for rule_id, count in rule_failures.items()
        if count > 0
    }

    check(
        f"{name}: expected rule failures",
        dict(sorted(actual_failures.items())),
        dict(sorted(case["failures"].items())),
    )

    check(
        f"{name}: evaluated counts per rule",
        set(evaluated_by_rule.values()),
        {case["evaluated"]},
    )

    check(
        f"{name}: metric count consistency",
        all(
            row.evaluated_count >= 0
            and row.passed_count >= 0
            and row.failed_count >= 0
            and row.evaluated_count
            == row.passed_count + row.failed_count
            for row in rows
        ),
        True,
    )


# COMMAND ----------

# 3. Rule snapshot integrity.

import hashlib


def checksum(value):
    return hashlib.sha256(
        value.encode("utf-8")
    ).hexdigest()


def canonical_json(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


snapshots = read_table("metadata", "dq_batch_rules")

for batch_key, rows in metrics_by_batch.items():
    query_id, batch_id, dataset = batch_key

    snapshot_id = checksum(
        canonical_json(
            [query_id, batch_id, dataset]
        )
    )

    matching = (
        snapshots.filter(
            F.col("snapshot_id") == snapshot_id
        )
        .limit(2)
        .collect()
    )

    check(
        f"{dataset}/{batch_id}: unique snapshot",
        len(matching),
        1,
    )

    if len(matching) != 1:
        continue

    snapshot = matching[0]

    check(
        f"{dataset}/{batch_id}: snapshot checksum",
        checksum(snapshot.rules_json),
        snapshot.rules_checksum,
    )

    check(
        f"{dataset}/{batch_id}: snapshot identity",
        (
            snapshot.query_id,
            snapshot.micro_batch_id,
            snapshot.dataset_name,
        ),
        batch_key,
    )

    rules = json.loads(snapshot.rules_json)

    expected_rules = {
        (rule["rule_id"], rule["rule_version"])
        for rule in rules
    }

    actual_rules = {
        (row.rule_id, row.rule_version)
        for row in rows
    }

    check(
        f"{dataset}/{batch_id}: rule version coverage",
        actual_rules,
        expected_rules,
    )

    check(
        f"{dataset}/{batch_id}: unique rule results",
        len(actual_rules),
        len(rows),
    )

    check(
        f"{dataset}/{batch_id}: result identities",
        all(
            row.result_id
            == checksum(
                canonical_json(
                    [
                        query_id,
                        batch_id,
                        dataset,
                        row.rule_id,
                        row.rule_version,
                    ]
                )
            )
            for row in rows
        ),
        True,
    )


# COMMAND ----------

# 4. Silver current records and SCD Type 2 history.

for name, case in TEST_CASES.items():
    current = test_records(
        read_table("processed", name),
        case,
    )

    check(
        f"{name}: accepted current records",
        current.count(),
        1,
    )

customer_history = (
    read_table("processed", "customers_history")
    .filter(F.col("CustomerID") == 10100)
    .orderBy("EffectiveFrom")
    .collect()
)

check(
    "Customer SCD: historical versions",
    len(customer_history),
    2,
)

if len(customer_history) == 2:
    previous, current = customer_history

    check("Customer SCD: previous city", previous.City, "Calgary")
    check("Customer SCD: current city", current.City, "Toronto")

    check("Customer SCD: previous flag", previous.IsCurrent, False)
    check("Customer SCD: current flag", current.IsCurrent, True)

    check(
        "Customer SCD: effective interval continuity",
        previous.EffectiveTo,
        current.EffectiveFrom,
    )

    check(
        "Customer SCD: open current interval",
        current.EffectiveTo,
        None,
    )


# COMMAND ----------

# 5. Historical sales eligibility and Gold reconciliation.

sale = read_table("processed", "sales").filter(
    F.col("SaleID") == 11000
)

customer_history_df = read_table(
    "processed", "customers_history"
)

product_history_df = read_table(
    "processed", "products_history"
)


def eligible_dimension(sales_df, dimension_df, key):
    return sales_df.alias("s").join(
        dimension_df.alias("d"),
        (F.col(f"s.{key}") == F.col(f"d.{key}"))
        & (
            F.col("s.SaleDate")
            >= F.col("d.EffectiveFrom")
        )
        & (
            F.col("d.EffectiveTo").isNull()
            | (
                F.col("s.SaleDate")
                < F.col("d.EffectiveTo")
            )
        ),
        "left_semi",
    )


eligible_sales = eligible_dimension(
    sale,
    customer_history_df,
    "CustomerID",
)

eligible_sales = eligible_dimension(
    eligible_sales,
    product_history_df,
    "ProductID",
)

eligible_count = eligible_sales.count()

gold = read_table(
    "aggregated", "sales_summary"
).filter(F.col("SaleID") == 11000)

pending = read_table(
    "quarantine", "pending_sales"
).filter(F.col("SaleID") == 11000)

check(
    "Gold: historically eligible sales",
    gold.count(),
    eligible_count,
)

check(
    "Gold: pending sales",
    pending.count(),
    1 - eligible_count,
)

if eligible_count == 1:
    check(
        "Gold: sales total amount",
        float(gold.select("TotalAmount").first()[0]),
        200.0,
    )
else:
    print(
        "INFO: Regression sale is pending because "
        "its SaleDate does not match the effective "
        "dimension intervals."
    )


# COMMAND ----------

# 6. Pipeline audit verification.

audit = (
    read_table("metadata", "audit_table")
    .filter(F.col("run_id") == RUN_ID)
)

successful_stages = {
    row.stage
    for row in audit.filter(
        F.col("status") == "SUCCEEDED"
    ).select("stage").distinct().collect()
}

for stage in (
    "01_ingestion",
    "02_transformation",
    "03_aggregation",
    "04_validation",
):
    check(
        f"Audit: {stage} succeeded",
        stage in successful_stages,
        True,
    )

check(
    "Audit: failed execution events",
    audit.filter(F.col("status") == "FAILED").count(),
    0,
)

successful_batches = {
    (
        row.query_id,
        row.micro_batch_id,
        row.dataset,
    )
    for row in audit.filter(
        (
            F.col("stage")
            == "02_transformation_micro_batch"
        )
        & (F.col("status") == "SUCCEEDED")
    ).select(
        "query_id",
        "micro_batch_id",
        "dataset",
    ).collect()
}

check(
    "DQ metrics backed by successful batch audits",
    set(metrics_by_batch).issubset(successful_batches),
    True,
)


# COMMAND ----------

# 7. Storage optimization configuration.

display(
    spark.sql(
        f"DESCRIBE DETAIL {CATALOG}.processed.sales"
    ).select(
        "format",
        "location",
        "partitionColumns",
        "numFiles",
        "sizeInBytes",
    )
)


# COMMAND ----------

# 8. Consolidated regression results.

summary = spark.createDataFrame(results)

display(summary.orderBy("status", "check"))

passed = sum(
    row["status"] == "PASS"
    for row in results
)

failed = len(results) - passed

print("=" * 60)
print("DEV DQ REGRESSION VALIDATION")
print(f"Catalog: {CATALOG}")
print(f"Pipeline run: {RUN_ID}")
print(f"Total checks: {len(results)}")
print(f"Passed: {passed}")
print(f"Failed: {failed}")
print("=" * 60)

if failed:
    raise AssertionError(
        f"DQ regression validation failed: {failed} checks"
    )

print("REGRESSION VALIDATION PASSED")