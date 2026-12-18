"""Execution entry point for end-to-end pipeline validation."""

import argparse

from pyspark.sql import SparkSession, Window, functions as F

from src.config import Config
from src.incremental import audited, reports, table
from src.quality import reconcile
from src.sample import SCHEMAS


PARQUET_REPORTS = (
    "sales_summary",
    "top_customers",
    "top_products",
)


def gold_table(spark, cfg, name):
    """Read a persisted Gold Delta table."""

    return spark.table(
        table(cfg, "aggregated", name)
    )


def validate_unique(df, keys, label):
    """Validate business-key uniqueness and completeness."""

    null_condition = F.lit(False)

    for key in keys:
        null_condition = (
            null_condition | F.col(key).isNull()
        )

    if df.filter(null_condition).limit(1).count():
        raise ValueError(f"Null business key: {label}")

    if (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") != 1)
        .limit(1)
        .count()
    ):
        raise ValueError(f"Duplicate business key: {label}")


def validate_sales(spark, cfg):
    """Validate persisted sales coverage and uniqueness."""

    sales = spark.table(cfg.table("sales"))

    summary = gold_table(
        spark,
        cfg,
        "sales_summary",
    )

    pending = spark.table(
        table(cfg, "quarantine", "pending_sales")
    )

    validate_unique(
        sales,
        ["SaleID"],
        "Silver sales",
    )

    validate_unique(
        summary,
        ["SaleID"],
        "Gold sales summary",
    )

    validate_unique(
        pending,
        ["SaleID"],
        "Pending sales",
    )

    reconcile(
        sales.select("SaleID"),
        summary.select("SaleID").unionByName(
            pending.select("SaleID")
        ),
    )

    print("Sales coverage and uniqueness validated")


def validate_dimensions(spark, cfg):
    """Validate SCD Type 2 history integrity."""

    for name in ("customers", "products"):
        columns = SCHEMAS[name].fieldNames()
        key = columns[0]

        hist = spark.table(
            cfg.table(name + "_history")
        )

        validate_unique(
            hist,
            ["DimensionKey"],
            f"{name} history",
        )

        validate_unique(
            hist,
            [key, "EffectiveFrom"],
            f"{name} effective versions",
        )

        if (
            hist.filter(
                F.col("IsCurrent").isNull()
                | (
                    F.col("IsCurrent")
                    != F.col("EffectiveTo").isNull()
                )
            )
            .limit(1)
            .count()
        ):
            raise ValueError(
                f"Invalid current history flag: {name}"
            )

        if (
            hist.groupBy(key)
            .agg(
                F.sum(
                    F.col("IsCurrent").cast("int")
                ).alias("n")
            )
            .filter("n != 1")
            .limit(1)
            .count()
        ):
            raise ValueError(
                f"Invalid current history: {name}"
            )

        window = Window.partitionBy(key).orderBy(
            "EffectiveFrom"
        )

        checked = hist.withColumn(
            "_next",
            F.lead("EffectiveFrom").over(window),
        )

        if (
            checked.filter(
                ~F.col("EffectiveTo").eqNullSafe(
                    F.col("_next")
                )
                | (
                    F.col("EffectiveTo")
                    <= F.col("EffectiveFrom")
                )
            )
            .limit(1)
            .count()
        ):
            raise ValueError(
                f"Invalid effective intervals: {name}"
            )

        reconcile(
            spark.table(cfg.table(name)).select(*columns),
            hist.filter("IsCurrent").select(*columns),
        )

        print(f"Dimension history validated: {name}")


def validate_reporting(spark, cfg):
    """Validate persisted reporting table integrity."""

    summary = gold_table(
        spark,
        cfg,
        "sales_summary",
    )

    customers = gold_table(
        spark,
        cfg,
        "customer_revenue",
    )

    products = gold_table(
        spark,
        cfg,
        "top_products",
    )

    top_customers = gold_table(
        spark,
        cfg,
        "top_customers",
    )

    customer_keys = [
        "CustomerID",
        "CustomerName",
    ]

    product_keys = [
        "ProductID",
        "ProductName",
    ]

    validate_unique(
        customers,
        customer_keys,
        "Customer revenue",
    )

    validate_unique(
        products,
        product_keys,
        "Product revenue",
    )

    validate_unique(
        top_customers,
        customer_keys,
        "Top customers",
    )

    reconcile(
        summary.select(*customer_keys).distinct(),
        customers.select(*customer_keys),
    )

    reconcile(
        summary.select(*product_keys).distinct(),
        products.select(*product_keys),
    )

    expected_top = (
        customers.orderBy(
            F.desc("Revenue"),
            F.asc("CustomerID"),
            F.asc("CustomerName"),
        )
        .limit(3)
    )

    reconcile(
        expected_top,
        top_customers,
    )

    print("Gold reporting integrity validated")


def validate_full(spark, cfg):
    """Recompute historical outputs for full reconciliation."""

    outputs, pending = reports(spark, cfg)

    summary = outputs["sales_summary"].persist()

    try:
        reconcile(
            pending,
            spark.table(
                table(
                    cfg,
                    "quarantine",
                    "pending_sales",
                )
            ),
        )

        customer_revenue = (
            summary.groupBy(
                "CustomerID",
                "CustomerName",
            )
            .agg(
                F.sum("TotalAmount").alias("Revenue")
            )
        )

        expected_top = (
            customer_revenue.orderBy(
                F.desc("Revenue"),
                F.asc("CustomerID"),
                F.asc("CustomerName"),
            )
            .limit(3)
        )

        expected = {
            "sales_summary": summary,
            "customer_revenue": customer_revenue,
            "top_customers": expected_top,
            "top_products": outputs["top_products"],
        }

        for name, df in expected.items():
            reconcile(
                df,
                gold_table(spark, cfg, name),
            )

            print(f"Full reconciliation passed: {name}")

    finally:
        summary.unpersist()


def validate_parquet(spark, cfg):
    """Compare published Parquet snapshots with Gold Delta."""

    for name in PARQUET_REPORTS:
        parquet_output = spark.read.parquet(
            cfg.path(
                "processed",
                f"incremental/{name}/parquet",
            )
        )

        reconcile(
            gold_table(spark, cfg, name),
            parquet_output,
        )

        print(f"Parquet reconciliation passed: {name}")


def main():
    parser = argparse.ArgumentParser(
        description="Execute retail pipeline validation"
    )

    parser.add_argument("--account", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--run-id", required=True)

    parser.add_argument(
        "--validation-mode",
        choices=("standard", "full"),
        default="standard",
        help="Select routine or full historical validation",
    )

    parser.add_argument(
        "--validate-parquet",
        action="store_true",
        help="Validate published Parquet snapshots",
    )

    args = parser.parse_args()

    cfg = Config(
        args.account,
        args.catalog,
        args.scope,
    )

    if cfg.catalog not in (
        "retail_sales_v2_dev",
        "retail_sales_v2_prod",
    ):
        raise ValueError(
            f"Unsupported pipeline catalog: {cfg.catalog}"
        )

    spark = SparkSession.builder.getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sql(f"USE CATALOG `{cfg.catalog}`")

    with audited(
        spark,
        cfg,
        args.run_id,
        "04_validation",
    ):
        validate_sales(spark, cfg)

        validate_dimensions(spark, cfg)

        validate_reporting(spark, cfg)

        if args.validation_mode == "full":
            validate_full(spark, cfg)

        if args.validate_parquet:
            validate_parquet(spark, cfg)

        print(
            f"Validation completed: "
            f"{args.validation_mode}"
        )


if __name__ == "__main__":
    main()