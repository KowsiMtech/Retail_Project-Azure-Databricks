"""Execution entry point for versioned database deployment."""

import argparse
from importlib.resources import as_file, files

from pyspark.sql import SparkSession

from src.config import Config
from src.migrations import run_migrations, validate_environment


def main():
    parser = argparse.ArgumentParser(
        description="Execute retail database deployment"
    )

    parser.add_argument("--account", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--git-commit", required=True)

    args = parser.parse_args()

    cfg = Config(
        args.account,
        args.catalog,
        args.scope,
    )

    validate_environment(cfg)

    spark = SparkSession.builder.getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sql(f"USE CATALOG `{cfg.catalog}`")

    sql_resources = files("src").joinpath("sql")

    with as_file(sql_resources) as sql_root:
        results = run_migrations(
            spark=spark,
            cfg=cfg,
            sql_root=sql_root,
            phase="pre_pipeline",
            git_commit=args.git_commit,
        )

    for migration_id, status in results.items():
        print(f"{migration_id}: {status}")


if __name__ == "__main__":
    main()