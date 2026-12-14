"""Execution entry point for the Silver transformation stage."""

import argparse

from pyspark.sql import SparkSession

from src.config import Config
from src.incremental import NAMES, audited
from src.autoloader import transform


def main():
    parser = argparse.ArgumentParser(
        description="Execute retail Silver transformation"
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

    with audited(spark, cfg, args.run_id, "02_transformation"):
        for name in NAMES:
            transform(spark, cfg, name, args.run_id)


if __name__ == "__main__":
    main()