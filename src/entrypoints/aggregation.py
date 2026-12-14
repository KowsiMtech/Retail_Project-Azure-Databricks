"""Execution entry point for the Gold aggregation stage."""

import argparse

from pyspark.sql import SparkSession

from src.config import Config
from src.incremental import audited, reports, replace, table


def main():
    parser = argparse.ArgumentParser(
        description="Execute retail Gold aggregation"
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

    with audited(spark, cfg, args.run_id, "03_aggregation"):
        outputs, pending = reports(spark, cfg)

        replace(
            pending,
            table(cfg, "quarantine", "pending_sales"),
        )

        for name, df in outputs.items():
            target_table = table(cfg, "aggregated", name)

            df.write.format("delta").mode("overwrite").saveAsTable(
                target_table
            )

            df.write.format("parquet").mode("overwrite").save(
                cfg.path("processed", f"incremental/{name}/parquet")
            )


if __name__ == "__main__":
    main()