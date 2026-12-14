"""Execution entry point for the Bronze ingestion stage."""

import argparse

from pyspark.sql import SparkSession

from src.config import Config
from src.incremental import NAMES, audited
from src.autoloader import ingest


def main():
    parser = argparse.ArgumentParser(
        description="Execute retail Bronze ingestion"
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

    with audited(spark, cfg, args.run_id, "01_ingestion"):
        for name in NAMES:
            ingest(spark, cfg, name)


if __name__ == "__main__":
    main()