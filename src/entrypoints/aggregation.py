"""Execution entry point for the Gold aggregation stage."""

import argparse

from pyspark.sql import SparkSession

from src.config import Config
from src.gold import run_incremental_gold
from src.incremental import audited, table


PARQUET_REPORTS = (
    "sales_summary",
    "top_customers",
    "top_products",
)


def publish_reports(spark, cfg):
    """Publish optional Parquet snapshots from Gold Delta tables."""

    for name in PARQUET_REPORTS:
        target = table(cfg, "aggregated", name)

        if not spark.catalog.tableExists(target):
            raise RuntimeError(
                f"Missing Gold reporting table: {target}"
            )

        (
            spark.table(target)
            .write
            .format("parquet")
            .mode("overwrite")
            .save(
                cfg.path(
                    "processed",
                    f"incremental/{name}/parquet",
                )
            )
        )


def main():
    parser = argparse.ArgumentParser(
        description="Execute retail Gold aggregation"
    )

    parser.add_argument("--account", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--run-id", required=True)

    parser.add_argument(
        "--publish-parquet",
        action="store_true",
        help="Publish optional Gold Parquet snapshots",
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
        "03_aggregation",
    ):
        run_incremental_gold(spark, cfg)

        if args.publish_parquet:
            publish_reports(spark, cfg)

            print("Gold Parquet snapshots published")

        else:
            print("Optional Parquet publication skipped")


if __name__ == "__main__":
    main()