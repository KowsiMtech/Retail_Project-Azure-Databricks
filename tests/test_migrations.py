"""Unit tests for versioned database deployment utilities."""

from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from src.config import Config
from src.migrations import (
    BASELINE_SCRIPTS,
    MIGRATIONS,
    apply_migration,
    calculate_checksum,
    execute_sql,
    load_sql,
    migration_history_table,
    migrations_for_phase,
    missing_audit_columns,
    render_sql,
    split_sql,
    validate_environment,
)

SQL_ROOT = Path(__file__).resolve().parents[1] / "sql"


def test_load_sql():
    content = load_sql(SQL_ROOT, "ddl/02_schemas.sql")

    assert "CREATE SCHEMA IF NOT EXISTS" in content


def test_missing_sql_file():
    with pytest.raises(FileNotFoundError):
        load_sql(SQL_ROOT, "missing.sql")


def test_sql_path_traversal():
    with pytest.raises(ValueError, match="Invalid SQL script path"):
        load_sql(SQL_ROOT, "../requirements.txt")


def test_empty_sql_file(tmp_path):
    script = tmp_path / "empty.sql"
    script.write_text("   ", encoding="utf-8")

    with pytest.raises(ValueError, match="Empty SQL script"):
        load_sql(tmp_path, "empty.sql")


def test_checksum_is_deterministic():
    content = "SELECT 1;"

    assert calculate_checksum(content) == calculate_checksum(content)
    assert len(calculate_checksum(content)) == 64


def test_checksum_detects_changes():
    assert calculate_checksum("SELECT 1;") != calculate_checksum(
        "SELECT 2;"
    )


def test_checksum_normalizes_line_endings():
    assert calculate_checksum("SELECT 1;\r\n") == calculate_checksum(
        "SELECT 1;\n"
    )


def test_dev_sql_rendering():
    cfg = Config()
    content = load_sql(SQL_ROOT, "ddl/02_schemas.sql")

    rendered = render_sql(content, cfg)

    assert "retail_sales_v2_dev.raw" in rendered
    assert "${catalog}" not in rendered


def test_prod_sql_rendering():
    cfg = Config(
        account="stretailplatformprod001",
        catalog="retail_sales_v2_prod",
        scope="retail-prod-secrets",
    )

    content = load_sql(
        SQL_ROOT,
        "migrations/02_register_gold_external_tables.sql",
    )

    rendered = render_sql(content, cfg)

    assert "retail_sales_v2_prod.aggregated.sales_summary" in rendered
    assert "stretailplatformprod001.dfs.core.windows.net" in rendered
    assert "/retail_sales_v2_prod/incremental/" in rendered
    assert "retail_sales_v2_dev" not in rendered
    assert "${account}" not in rendered
    assert "${catalog}" not in rendered


def test_unknown_template_parameter():
    with pytest.raises(KeyError):
        render_sql("SELECT '${unknown}';", Config())


def test_reject_unrelated_catalog():
    cfg = Config(catalog="retail_dev")

    with pytest.raises(ValueError, match="Unsupported deployment catalog"):
        validate_environment(cfg)


def test_baseline_scripts_exist():
    for script in BASELINE_SCRIPTS:
        assert load_sql(SQL_ROOT, script)


def test_migration_scripts_exist():
    for migration in MIGRATIONS:
        assert load_sql(SQL_ROOT, migration.script_name)


def test_unique_migration_ids():
    migration_ids = [
        migration.migration_id
        for migration in MIGRATIONS
    ]

    assert len(migration_ids) == len(set(migration_ids))


def test_pre_pipeline_migrations():
    migrations = migrations_for_phase("pre_pipeline")

    assert len(migrations) == 2

    assert [m.migration_id for m in migrations] == [
        "001_micro_batch_audit",
        "002_register_gold_external_tables",
    ]


def test_post_pipeline_migrations():
    migrations = migrations_for_phase("post_pipeline")

    assert len(migrations) == 0

def test_invalid_migration_phase():
    with pytest.raises(ValueError, match="Unsupported migration phase"):
        migrations_for_phase("invalid")


def test_migration_history_table():
    assert migration_history_table(Config()) == (
        "retail_sales_v2_dev.metadata.schema_migrations"
    )


def test_split_baseline_schemas():
    content = load_sql(SQL_ROOT, "ddl/02_schemas.sql")
    rendered = render_sql(content, Config())

    assert len(split_sql(rendered)) == 5


def test_split_gold_registration():
    content = load_sql(
        SQL_ROOT,
        "migrations/02_register_gold_external_tables.sql",
    )

    rendered = render_sql(content, Config())

    assert len(split_sql(rendered)) == 3


def test_split_sql_with_comments():
    content = """
    -- Deployment comment
    SELECT 1;
    -- Another comment
    SELECT 2;
    """

    assert split_sql(content) == ("SELECT 1", "SELECT 2")


def test_split_sql_with_quoted_semicolon():
    assert split_sql("SELECT 'a;b'; SELECT 2;") == (
        "SELECT 'a;b'",
        "SELECT 2",
    )


def test_split_sql_with_escaped_quote():
    assert split_sql("SELECT 'it''s valid';") == (
        "SELECT 'it''s valid'",
    )


def test_split_sql_unterminated_quote():
    with pytest.raises(ValueError, match="Unterminated"):
        split_sql("SELECT 'invalid;")


def test_split_sql_rejects_block_comments():
    with pytest.raises(ValueError, match="Block comments"):
        split_sql("/* comment */ SELECT 1;")


def test_split_sql_ignores_empty_statements():
    assert split_sql(";; SELECT 1;;;") == ("SELECT 1",)


def test_execute_sql_in_order():
    spark = Mock()

    execute_sql(spark, "SELECT 1; SELECT 2;")

    statements = [
        call.args[0]
        for call in spark.sql.call_args_list
    ]

    assert statements == ["SELECT 1", "SELECT 2"]


def test_audit_columns_both_missing():
    assert missing_audit_columns({}) == {
        "micro_batch_id": "bigint",
        "query_id": "string",
    }


def test_audit_columns_partially_present():
    assert missing_audit_columns(
        {"micro_batch_id": "bigint"}
    ) == {"query_id": "string"}


def test_audit_columns_already_present():
    assert missing_audit_columns(
        {
            "micro_batch_id": "bigint",
            "query_id": "string",
        }
    ) == {}


def test_audit_columns_case_normalization():
    assert missing_audit_columns(
        {
            "MICRO_BATCH_ID": "BIGINT",
            "QUERY_ID": "STRING",
        }
    ) == {}


def test_audit_columns_incompatible_type():
    with pytest.raises(RuntimeError, match="Incompatible audit column"):
        missing_audit_columns(
            {"micro_batch_id": "string"}
        )


def test_applied_migration_is_skipped():
    spark = Mock()

    with (
        patch(
            "src.migrations.migration_is_applied",
            return_value=True,
        ),
        patch("src.migrations.verify_migration") as verify,
        patch("src.migrations.start_attempt") as start,
    ):
        result = apply_migration(
            spark,
            Config(),
            SQL_ROOT,
            MIGRATIONS[0],
            "test-commit",
        )

    assert result == "SKIPPED"
    verify.assert_called_once()
    start.assert_not_called()


def test_successful_migration_records_history():
    spark = Mock()

    with (
        patch(
            "src.migrations.migration_is_applied",
            return_value=False,
        ),
        patch("src.migrations.start_attempt") as start,
        patch("src.migrations.reconcile_audit_schema") as reconcile,
        patch("src.migrations.finish_attempt") as finish,
    ):
        result = apply_migration(
            spark,
            Config(),
            SQL_ROOT,
            MIGRATIONS[0],
            "test-commit",
        )

    assert result == "SUCCEEDED"
    start.assert_called_once()
    reconcile.assert_called_once()
    finish.assert_called_once()

    assert finish.call_args.args[3] == "SUCCEEDED"
    assert start.call_args.args[5] == finish.call_args.args[2]


def test_failed_migration_records_history():
    spark = Mock()

    with (
        patch(
            "src.migrations.migration_is_applied",
            return_value=False,
        ),
        patch("src.migrations.start_attempt") as start,
        patch(
            "src.migrations.reconcile_audit_schema",
            side_effect=RuntimeError("Sensitive runtime details"),
        ),
        patch("src.migrations.finish_attempt") as finish,
    ):
        with pytest.raises(RuntimeError):
            apply_migration(
                spark,
                Config(),
                SQL_ROOT,
                MIGRATIONS[0],
                "test-commit",
            )

    start.assert_called_once()
    finish.assert_called_once()

    assert finish.call_args.args[3] == "FAILED"
    assert finish.call_args.args[4] == "RuntimeError"
    assert start.call_args.args[5] == finish.call_args.args[2]