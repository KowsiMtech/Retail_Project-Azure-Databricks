"""Unit tests for versioned database deployment utilities."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from src.config import Config
from src.migrations import (
    BASELINE_SCRIPTS,
    DQ_BASELINE_RULES,
    DQ_TABLE_SCHEMAS,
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
    verify_dq_seed_rules,
    verify_dq_tables,
    verify_migration,
    verify_incremental_gold,
)

SQL_ROOT = Path(__file__).resolve().parents[1] / "sql"


# =====================================================
# SQL loading and checksum tests
# =====================================================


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


# =====================================================
# Environment and SQL rendering tests
# =====================================================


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


# =====================================================
# Migration registration tests
# =====================================================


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

    assert len(migrations) == 5

    assert [m.migration_id for m in migrations] == [
        "001_micro_batch_audit",
        "002_register_gold_external_tables",
        "003_create_dq_metadata_tables",
        "004_seed_dq_rules",
        "005_enable_incremental_gold",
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


# =====================================================
# SQL parsing and execution tests
# =====================================================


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


# =====================================================
# Existing audit migration tests
# =====================================================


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


# =====================================================
# Existing migration lifecycle tests
# =====================================================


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


# =====================================================
# DQ migration SQL tests
# =====================================================


def test_dq_metadata_migration_statements():
    content = load_sql(
        SQL_ROOT,
        "migrations/03_create_dq_metadata_tables.sql",
    )

    rendered = render_sql(content, Config())
    statements = split_sql(rendered)

    assert len(statements) == 3

    for name in DQ_TABLE_SCHEMAS:
        assert any(
            f"retail_sales_v2_dev.metadata.{name}" in statement
            for statement in statements
        )


def test_dq_metadata_prod_rendering():
    cfg = Config(
        account="stretailplatformprod001",
        catalog="retail_sales_v2_prod",
        scope="",
    )

    content = load_sql(
        SQL_ROOT,
        "migrations/03_create_dq_metadata_tables.sql",
    )

    rendered = render_sql(content, cfg)

    for name in DQ_TABLE_SCHEMAS:
        assert f"retail_sales_v2_prod.metadata.{name}" in rendered

    assert "retail_sales_v2_dev" not in rendered
    assert "${catalog}" not in rendered


def test_dq_seed_migration_is_single_statement():
    content = load_sql(
        SQL_ROOT,
        "migrations/04_seed_dq_rules.sql",
    )

    rendered = render_sql(content, Config())

    assert len(split_sql(rendered)) == 1
    assert "MERGE INTO retail_sales_v2_dev.metadata.dq_rules" in rendered
    assert "WHEN NOT MATCHED THEN INSERT" in rendered
    assert "WHEN MATCHED THEN UPDATE" not in rendered


def test_dq_email_regex_rendering():
    content = load_sql(
        SQL_ROOT,
        "migrations/04_seed_dq_rules.sql",
    )

    rendered = render_sql(content, Config())

    assert r"^[^@ ]+@[^@ ]+\.[^@ ]+$" in rendered
    assert "$$" not in rendered


def test_dq_baseline_rule_counts():
    assert len(DQ_BASELINE_RULES) == 32

    counts = {
        "customers": 0,
        "products": 0,
        "sales": 0,
    }

    for definition in DQ_BASELINE_RULES.values():
        counts[definition[0]] += 1

    assert counts == {
        "customers": 11,
        "products": 11,
        "sales": 10,
    }


def test_dq_seed_contains_all_baseline_ids():
    content = load_sql(
        SQL_ROOT,
        "migrations/04_seed_dq_rules.sql",
    )

    for rule_id in DQ_BASELINE_RULES:
        assert content.count(f"'{rule_id}'") == 1


# =====================================================
# DQ metadata table verification fixtures
# =====================================================


def make_dq_table_mock():
    spark = Mock()
    tables = {}

    nullable_columns = {
        "dq_rules": {"operator", "rule_value"},
        "dq_rule_results": set(),
        "dq_batch_rules": set(),
    }

    for name, schema in DQ_TABLE_SCHEMAS.items():
        table_name = f"retail_sales_v2_dev.metadata.{name}"

        fields = [
            SimpleNamespace(
                name=column,
                dataType=Mock(
                    **{"simpleString.return_value": data_type}
                ),
                nullable=column in nullable_columns[name],
            )
            for column, data_type in schema.items()
        ]

        tables[table_name] = SimpleNamespace(
            schema=SimpleNamespace(fields=fields)
        )

    spark.catalog.tableExists.side_effect = (
        lambda name: name in tables
    )

    spark.table.side_effect = lambda name: tables[name]

    spark.sql.return_value.first.return_value = {
        "format": "delta",
    }

    spark.catalog.getTable.return_value = SimpleNamespace(
        tableType="MANAGED"
    )

    return spark, tables


# =====================================================
# DQ metadata table verification tests
# =====================================================


def test_verify_dq_tables_success():
    spark, _ = make_dq_table_mock()

    verify_dq_tables(spark, Config())

    assert spark.catalog.tableExists.call_count == 3
    assert spark.catalog.getTable.call_count == 3


def test_verify_dq_tables_missing_table():
    spark, tables = make_dq_table_mock()

    del tables["retail_sales_v2_dev.metadata.dq_rules"]

    with pytest.raises(RuntimeError, match="Missing DQ metadata table"):
        verify_dq_tables(spark, Config())


def test_verify_dq_tables_missing_column():
    spark, tables = make_dq_table_mock()

    table = tables["retail_sales_v2_dev.metadata.dq_rules"]
    table.schema.fields.pop()

    with pytest.raises(RuntimeError, match="Incompatible DQ schema"):
        verify_dq_tables(spark, Config())


def test_verify_dq_tables_incompatible_type():
    spark, tables = make_dq_table_mock()

    table = tables["retail_sales_v2_dev.metadata.dq_rules"]

    table.schema.fields[0].dataType.simpleString.return_value = "int"

    with pytest.raises(RuntimeError, match="Incompatible DQ schema"):
        verify_dq_tables(spark, Config())


def test_verify_dq_tables_incorrect_nullability():
    spark, tables = make_dq_table_mock()

    table = tables["retail_sales_v2_dev.metadata.dq_rules"]
    table.schema.fields[0].nullable = True

    with pytest.raises(RuntimeError, match="Incorrect nullability"):
        verify_dq_tables(spark, Config())


def test_verify_dq_tables_wrong_format():
    spark, _ = make_dq_table_mock()

    spark.sql.return_value.first.return_value = {
        "format": "parquet",
    }

    with pytest.raises(RuntimeError, match="Expected Delta table"):
        verify_dq_tables(spark, Config())


def test_verify_dq_tables_external_table():
    spark, _ = make_dq_table_mock()

    spark.catalog.getTable.return_value = SimpleNamespace(
        tableType="EXTERNAL"
    )

    with pytest.raises(RuntimeError, match="Expected managed table"):
        verify_dq_tables(spark, Config())


def test_verify_dq_tables_reject_unrelated_catalog():
    spark = Mock()

    with pytest.raises(ValueError, match="Unsupported deployment catalog"):
        verify_dq_tables(
            spark,
            Config(catalog="retail_dev"),
        )

    spark.table.assert_not_called()


# =====================================================
# DQ seed rule verification fixtures
# =====================================================


def make_baseline_rule_rows():
    rows = []

    for rule_id, definition in DQ_BASELINE_RULES.items():
        dataset, column, rule_type, operator, value = definition

        rows.append(
            SimpleNamespace(
                rule_id=rule_id,
                rule_version=1,
                dataset_name=dataset,
                column_name=column,
                rule_type=rule_type,
                operator=operator,
                rule_value=value,
                is_active=True,
            )
        )

    return rows


def make_dq_seed_mock(rows):
    spark = Mock()

    spark.table.return_value.select.return_value.collect.return_value = (
        rows
    )

    return spark


# =====================================================
# DQ seed rule verification tests
# =====================================================


def test_verify_dq_seed_rules_success():
    rows = make_baseline_rule_rows()
    spark = make_dq_seed_mock(rows)

    verify_dq_seed_rules(
        spark,
        Config(),
        require_initial_activation=True,
    )

    spark.table.assert_called_once_with(
        "retail_sales_v2_dev.metadata.dq_rules"
    )


def test_verify_dq_seed_rules_missing_rule():
    rows = make_baseline_rule_rows()
    rows.pop()

    spark = make_dq_seed_mock(rows)

    with pytest.raises(RuntimeError, match="Missing baseline DQ rules"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_empty_table():
    spark = make_dq_seed_mock([])

    with pytest.raises(RuntimeError, match="Missing baseline DQ rules"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_duplicate_version():
    rows = make_baseline_rule_rows()
    rows.append(rows[0])

    spark = make_dq_seed_mock(rows)

    with pytest.raises(RuntimeError, match="Duplicate DQ rule version"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_invalid_version():
    rows = make_baseline_rule_rows()
    rows[0].rule_version = 0

    spark = make_dq_seed_mock(rows)

    with pytest.raises(RuntimeError, match="Invalid DQ rule identity"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_invalid_identity():
    rows = make_baseline_rule_rows()
    rows[0].rule_id = ""

    spark = make_dq_seed_mock(rows)

    with pytest.raises(RuntimeError, match="Invalid DQ rule identity"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_definition_mismatch():
    rows = make_baseline_rule_rows()
    rows[0].column_name = "IncorrectColumn"

    spark = make_dq_seed_mock(rows)

    with pytest.raises(RuntimeError, match="Baseline DQ rule mismatch"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_operator_mismatch():
    rows = make_baseline_rule_rows()

    rule = next(
        row for row in rows
        if row.rule_id == "PRD_009"
    )

    rule.operator = "LT"

    spark = make_dq_seed_mock(rows)

    with pytest.raises(RuntimeError, match="Baseline DQ rule mismatch"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_value_mismatch():
    rows = make_baseline_rule_rows()

    rule = next(
        row for row in rows
        if row.rule_id == "PRD_009"
    )

    rule.rule_value = "100"

    spark = make_dq_seed_mock(rows)

    with pytest.raises(RuntimeError, match="Baseline DQ rule mismatch"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_multiple_active_versions():
    rows = make_baseline_rule_rows()

    version_two = SimpleNamespace(**vars(rows[0]))
    version_two.rule_version = 2

    rows.append(version_two)

    spark = make_dq_seed_mock(rows)

    with pytest.raises(RuntimeError, match="Multiple active versions"):
        verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_initial_version_inactive():
    rows = make_baseline_rule_rows()
    rows[0].is_active = False

    spark = make_dq_seed_mock(rows)

    with pytest.raises(
        RuntimeError,
        match="Initial DQ rule version is not active",
    ):
        verify_dq_seed_rules(
            spark,
            Config(),
            require_initial_activation=True,
        )


def test_verify_dq_seed_rules_future_version_allowed():
    rows = make_baseline_rule_rows()

    rows[0].is_active = False

    version_two = SimpleNamespace(**vars(rows[0]))
    version_two.rule_version = 2
    version_two.is_active = True

    rows.append(version_two)

    spark = make_dq_seed_mock(rows)

    verify_dq_seed_rules(
        spark,
        Config(),
        require_initial_activation=False,
    )


def test_verify_dq_seed_rules_initial_activation_rejects_version_two():
    rows = make_baseline_rule_rows()

    rows[0].is_active = False

    version_two = SimpleNamespace(**vars(rows[0]))
    version_two.rule_version = 2
    version_two.is_active = True

    rows.append(version_two)

    spark = make_dq_seed_mock(rows)

    with pytest.raises(
        RuntimeError,
        match="Initial DQ rule version is not active",
    ):
        verify_dq_seed_rules(
            spark,
            Config(),
            require_initial_activation=True,
        )


def test_verify_dq_seed_rules_additional_rule_allowed():
    rows = make_baseline_rule_rows()

    rows.append(
        SimpleNamespace(
            rule_id="CUS_012",
            rule_version=1,
            dataset_name="customers",
            column_name="Email",
            rule_type="MAX_LENGTH",
            operator=None,
            rule_value="254",
            is_active=True,
        )
    )

    spark = make_dq_seed_mock(rows)

    verify_dq_seed_rules(spark, Config())


def test_verify_dq_seed_rules_reject_unrelated_catalog():
    spark = Mock()

    with pytest.raises(ValueError, match="Unsupported deployment catalog"):
        verify_dq_seed_rules(
            spark,
            Config(catalog="retail_dev"),
        )

    spark.table.assert_not_called()


# =====================================================
# DQ migration execution handler tests
# =====================================================


def test_verify_migration_003_dispatch():
    spark = Mock()
    cfg = Config()

    with patch("src.migrations.verify_dq_tables") as verify:
        verify_migration(spark, cfg, MIGRATIONS[2])

    verify.assert_called_once_with(spark, cfg)


def test_verify_migration_004_dispatch():
    spark = Mock()
    cfg = Config()

    with patch("src.migrations.verify_dq_seed_rules") as verify:
        verify_migration(spark, cfg, MIGRATIONS[3])

    verify.assert_called_once_with(spark, cfg)


def test_apply_dq_metadata_migration():
    spark = Mock()
    cfg = Config()

    with (
        patch(
            "src.migrations.migration_is_applied",
            return_value=False,
        ),
        patch("src.migrations.start_attempt") as start,
        patch("src.migrations.execute_sql") as execute,
        patch("src.migrations.verify_dq_tables") as verify,
        patch("src.migrations.finish_attempt") as finish,
    ):
        result = apply_migration(
            spark,
            cfg,
            SQL_ROOT,
            MIGRATIONS[2],
            "test-commit",
        )

    assert result == "SUCCEEDED"

    start.assert_called_once()
    execute.assert_called_once()
    verify.assert_called_once_with(spark, cfg)
    finish.assert_called_once()

    assert finish.call_args.args[3] == "SUCCEEDED"
    assert start.call_args.args[5] == finish.call_args.args[2]


def test_apply_dq_seed_migration():
    spark = Mock()
    cfg = Config()

    with (
        patch(
            "src.migrations.migration_is_applied",
            return_value=False,
        ),
        patch("src.migrations.start_attempt") as start,
        patch("src.migrations.execute_sql") as execute,
        patch("src.migrations.verify_dq_seed_rules") as verify,
        patch("src.migrations.finish_attempt") as finish,
    ):
        result = apply_migration(
            spark,
            cfg,
            SQL_ROOT,
            MIGRATIONS[3],
            "test-commit",
        )

    assert result == "SUCCEEDED"

    start.assert_called_once()
    execute.assert_called_once()

    verify.assert_called_once_with(
        spark,
        cfg,
        require_initial_activation=True,
    )

    assert finish.call_args.args[3] == "SUCCEEDED"
    assert start.call_args.args[5] == finish.call_args.args[2]


@pytest.mark.parametrize("migration_index", [2, 3])
def test_applied_dq_migration_is_skipped(migration_index):
    spark = Mock()

    with (
        patch(
            "src.migrations.migration_is_applied",
            return_value=True,
        ),
        patch("src.migrations.verify_migration") as verify,
        patch("src.migrations.execute_sql") as execute,
        patch("src.migrations.start_attempt") as start,
    ):
        result = apply_migration(
            spark,
            Config(),
            SQL_ROOT,
            MIGRATIONS[migration_index],
            "test-commit",
        )

    assert result == "SKIPPED"

    verify.assert_called_once()
    execute.assert_not_called()
    start.assert_not_called()


def test_dq_seed_verification_failure_records_history():
    spark = Mock()

    with (
        patch(
            "src.migrations.migration_is_applied",
            return_value=False,
        ),
        patch("src.migrations.start_attempt") as start,
        patch("src.migrations.execute_sql"),
        patch(
            "src.migrations.verify_dq_seed_rules",
            side_effect=RuntimeError("Invalid baseline rules"),
        ),
        patch("src.migrations.finish_attempt") as finish,
    ):
        with pytest.raises(
            RuntimeError,
            match="Invalid baseline rules",
        ):
            apply_migration(
                spark,
                Config(),
                SQL_ROOT,
                MIGRATIONS[3],
                "test-commit",
            )

    start.assert_called_once()
    finish.assert_called_once()

    assert finish.call_args.args[3] == "FAILED"
    assert finish.call_args.args[4] == "RuntimeError"
    assert start.call_args.args[5] == finish.call_args.args[2]

# Incremental Gold migration tests


def make_incremental_gold_mock():
    spark = Mock()
    cfg = Config()
    fields = [
        SimpleNamespace(name=name, dataType=Mock(
            **{"simpleString.return_value": dtype}
        ))
        for name, dtype in (
            ("CustomerID", "int"),
            ("CustomerName", "string"),
            ("Revenue", "double"),
        )
    ]
    spark.table.return_value.schema.fields = fields
    spark.catalog.tableExists.return_value = True
    spark.catalog.getTable.return_value.tableType = "EXTERNAL"
    detail = {
        "location": cfg.path("processed", "incremental/customer_revenue/delta"),
        "format": "delta",
        "properties": {"delta.enableChangeDataFeed": "true"},
    }
    spark.sql.return_value.first.return_value = detail
    return spark, detail


@pytest.mark.parametrize("catalog,account", [
    ("retail_sales_v2_dev", "stretailplatformdev001"),
    ("retail_sales_v2_prod", "stretailplatformprod001"),
])
def test_incremental_gold_sql(catalog, account):
    cfg = Config(catalog=catalog, account=account, scope="")
    rendered = render_sql(load_sql(SQL_ROOT, MIGRATIONS[4].script_name), cfg)
    statements = split_sql(rendered)
    assert len(statements) == 2
    assert f"ALTER TABLE {catalog}.aggregated.sales_summary" in statements[0]
    assert "delta.enableChangeDataFeed" in statements[0]
    assert f"{catalog}.aggregated.customer_revenue" in statements[1]
    assert cfg.path("processed", "incremental/customer_revenue/delta") in statements[1]


def test_verify_incremental_gold_success():
    spark, _ = make_incremental_gold_mock()
    verify_incremental_gold(spark, Config())


def test_verify_incremental_gold_missing_table():
    spark, _ = make_incremental_gold_mock()
    spark.catalog.tableExists.return_value = False
    with pytest.raises(RuntimeError, match="Missing Gold table"):
        verify_incremental_gold(spark, Config())


def test_verify_incremental_gold_wrong_schema():
    spark, _ = make_incremental_gold_mock()
    spark.table.return_value.schema.fields.pop()
    with pytest.raises(RuntimeError, match="Incompatible Gold schema"):
        verify_incremental_gold(spark, Config())


@pytest.mark.parametrize("key,value,message", [
    ("location", "wrong", "Unexpected storage location"),
    ("format", "parquet", "Unexpected table format"),
    ("properties", {}, "Change Data Feed is not enabled"),
])
def test_verify_incremental_gold_invalid_detail(key, value, message):
    spark, detail = make_incremental_gold_mock()
    detail[key] = value
    with pytest.raises(RuntimeError, match=message):
        verify_incremental_gold(spark, Config())


def test_verify_incremental_gold_managed_table():
    spark, _ = make_incremental_gold_mock()
    spark.catalog.getTable.return_value.tableType = "MANAGED"
    with pytest.raises(RuntimeError, match="Expected an external table"):
        verify_incremental_gold(spark, Config())


def test_verify_migration_005_dispatch():
    spark = Mock()
    cfg = Config()
    with patch("src.migrations.verify_incremental_gold") as verify:
        verify_migration(spark, cfg, MIGRATIONS[4])
    verify.assert_called_once_with(spark, cfg)


@pytest.mark.parametrize("applied,fail", [(True, False), (False, False), (False, True)])
def test_apply_incremental_gold_migration(applied, fail):
    spark = Mock()
    cfg = Config()
    with (
        patch("src.migrations.migration_is_applied", return_value=applied),
        patch("src.migrations.start_attempt") as start,
        patch("src.migrations.execute_sql") as execute,
        patch("src.migrations.verify_incremental_gold",
              side_effect=RuntimeError("Invalid Gold") if fail else None) as verify,
        patch("src.migrations.finish_attempt") as finish,
    ):
        if fail:
            with pytest.raises(RuntimeError, match="Invalid Gold"):
                apply_migration(spark, cfg, SQL_ROOT, MIGRATIONS[4], "test-commit")
        else:
            result = apply_migration(spark, cfg, SQL_ROOT, MIGRATIONS[4], "test-commit")
            assert result == ("SKIPPED" if applied else "SUCCEEDED")
    verify.assert_called_once_with(spark, cfg)
    if applied:
        start.assert_not_called()
        execute.assert_not_called()
        finish.assert_not_called()
    else:
        start.assert_called_once()
        execute.assert_called_once()
        finish.assert_called_once()
        assert finish.call_args.args[3] == ("FAILED" if fail else "SUCCEEDED")
        assert start.call_args.args[5] == finish.call_args.args[2]
