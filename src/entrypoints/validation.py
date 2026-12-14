"""Execution entry point for end-to-end pipeline validation."""

import argparse

from pyspark.sql import SparkSession, Window, functions as F

from src.config import Config
from src.incremental import audited, reports, table
from src.sample import SCHEMAS
from src.quality import reconcile


def main():
    parser = argparse.ArgumentParser(
        description="Execute retail pipeline validation"
    )

    parser.add_argument("--account", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--run-id", required=True)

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

    with audited(spark, cfg, args.run_id, "04_validation"):
        outputs, pending = reports(spark, cfg)

        reconcile(
            pending,
            spark.table(
                table(cfg, "quarantine", "pending_sales")
            ),
        )

        sales = spark.table(cfg.table("sales"))
        summary = outputs["sales_summary"]

        # Validate fact uniqueness.
        if (
            summary.groupBy("SaleID")
            .count()
            .filter("count != 1")
            .limit(1)
            .count()
        ):
            raise ValueError("Duplicate fact in summary")

        # Reconcile processed sales with matched and pending sales.
        reconcile(
            sales.select("SaleID"),
            summary.select("SaleID").unionByName(
                pending.select("SaleID")
            ),
        )

        # Validate historical dimensions.
        for name in ("customers", "products"):
            columns = SCHEMAS[name].fieldNames()
            key = columns[0]

            hist = spark.table(
                cfg.table(name + "_history")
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
                raise ValueError("Invalid current history")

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
                    "Invalid dimension effective intervals"
                )

            reconcile(
                spark.table(cfg.table(name)).select(*columns),
                hist.filter("IsCurrent").select(*columns),
            )

        # Reconcile persisted Gold outputs.
        for name, df in outputs.items():
            delta_output = spark.table(
                table(cfg, "aggregated", name)
            )

            parquet_output = spark.read.parquet(
                cfg.path(
                    "processed",
                    f"incremental/{name}/parquet",
                )
            )

            reconcile(df, delta_output)
            reconcile(df, parquet_output)


if __name__ == "__main__":
    main()
    