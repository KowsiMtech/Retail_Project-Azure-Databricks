"""Versioned database deployment and migration utilities."""

from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from string import Template
from uuid import uuid4

from src.config import Config


@dataclass(frozen=True)
class Migration:
    """Definition of a versioned database migration."""

    migration_id: str
    script_name: str
    phase: str


BASELINE_SCRIPTS = (
    "ddl/02_schemas.sql",
    "ddl/03_audit.sql",
    "ddl/05_schema_migrations.sql",
)

MIGRATIONS = (
    Migration(
        migration_id="001_micro_batch_audit",
        script_name="migrations/01_micro_batch_audit.sql",
        phase="pre_pipeline",
    ),
    Migration(
        migration_id="002_register_gold_external_tables",
        script_name="migrations/02_register_gold_external_tables.sql",
        phase="pre_pipeline",
    ),
    Migration(
        migration_id="003_create_dq_metadata_tables",
        script_name="migrations/03_create_dq_metadata_tables.sql",
        phase="pre_pipeline",
    ),
    Migration(
        migration_id="004_seed_dq_rules",
        script_name="migrations/04_seed_dq_rules.sql",
        phase="pre_pipeline",
    ),
    Migration(
        migration_id="005_enable_incremental_gold",
        script_name="migrations/05_enable_incremental_gold.sql",
        phase="pre_pipeline",
    ),
)

AUDIT_COLUMNS = {
    "micro_batch_id": "bigint",
    "query_id": "string",
}

GOLD_TABLES = (
    "sales_summary",
    "top_customers",
    "top_products",
)


DQ_TABLE_SCHEMAS = {
    "dq_rules": {
        "rule_id": "string",
        "rule_version": "int",
        "dataset_name": "string",
        "column_name": "string",
        "rule_type": "string",
        "operator": "string",
        "rule_value": "string",
        "description": "string",
        "is_active": "boolean",
        "created_at": "timestamp",
    },
    "dq_rule_results": {
        "result_id": "string",
        "run_id": "string",
        "query_id": "string",
        "micro_batch_id": "bigint",
        "dataset_name": "string",
        "rule_id": "string",
        "rule_version": "int",
        "evaluated_count": "bigint",
        "passed_count": "bigint",
        "failed_count": "bigint",
        "executed_at": "timestamp",
    },
    "dq_batch_rules": {
        "snapshot_id": "string",
        "query_id": "string",
        "micro_batch_id": "bigint",
        "dataset_name": "string",
        "rules_json": "string",
        "rules_checksum": "string",
        "created_at": "timestamp",
    },
}



DQ_BASELINE_RULES = {'CUS_001': ('customers', 'CustomerID', 'NOT_NULL', None, None),
 'CUS_002': ('customers', 'CustomerName', 'NOT_NULL', None, None),
 'CUS_003': ('customers', 'City', 'NOT_NULL', None, None),
 'CUS_004': ('customers', 'Email', 'NOT_NULL', None, None),
 'CUS_005': ('customers', 'RegistrationDate', 'NOT_NULL', None, None),
 'CUS_006': ('customers', 'UpdatedAt', 'NOT_NULL', None, None),
 'CUS_007': ('customers', 'CustomerID', 'COMPARISON', 'GT', '0'),
 'CUS_008': ('customers', 'CustomerName', 'NOT_EMPTY', None, None),
 'CUS_009': ('customers', 'City', 'NOT_EMPTY', None, None),
 'CUS_010': ('customers', 'Email', 'NOT_EMPTY', None, None),
 'CUS_011': ('customers', 'Email', 'REGEX', None, '^[^@ ]+@[^@ ]+\\.[^@ ]+$'),
 'PRD_001': ('products', 'ProductID', 'NOT_NULL', None, None),
 'PRD_002': ('products', 'ProductName', 'NOT_NULL', None, None),
 'PRD_003': ('products', 'Category', 'NOT_NULL', None, None),
 'PRD_004': ('products', 'Price', 'NOT_NULL', None, None),
 'PRD_005': ('products', 'UpdatedAt', 'NOT_NULL', None, None),
 'PRD_006': ('products', 'ProductID', 'COMPARISON', 'GT', '0'),
 'PRD_007': ('products', 'ProductName', 'NOT_EMPTY', None, None),
 'PRD_008': ('products', 'Category', 'NOT_EMPTY', None, None),
 'PRD_009': ('products', 'Price', 'COMPARISON', 'GT', '0'),
 'PRD_010': ('products', 'Price', 'NOT_NAN', None, None),
 'PRD_011': ('products', 'Price', 'IS_FINITE', None, None),
 'SAL_001': ('sales', 'SaleID', 'NOT_NULL', None, None),
 'SAL_002': ('sales', 'CustomerID', 'NOT_NULL', None, None),
 'SAL_003': ('sales', 'ProductID', 'NOT_NULL', None, None),
 'SAL_004': ('sales', 'Quantity', 'NOT_NULL', None, None),
 'SAL_005': ('sales', 'SaleDate', 'NOT_NULL', None, None),
 'SAL_006': ('sales', 'UpdatedAt', 'NOT_NULL', None, None),
 'SAL_007': ('sales', 'SaleID', 'COMPARISON', 'GT', '0'),
 'SAL_008': ('sales', 'CustomerID', 'COMPARISON', 'GT', '0'),
 'SAL_009': ('sales', 'ProductID', 'COMPARISON', 'GT', '0'),
 'SAL_010': ('sales', 'Quantity', 'COMPARISON', 'GT', '0')}


SUPPORTED_CATALOGS = {
    "retail_sales_v2_dev",
    "retail_sales_v2_prod",
}


def validate_environment(cfg: Config) -> None:
    """Prevent deployment into unrelated catalogs."""
    if cfg.catalog not in SUPPORTED_CATALOGS:
        raise ValueError(
            f"Unsupported deployment catalog: {cfg.catalog}"
        )


def load_sql(sql_root: Path, script_name: str) -> str:
    """Load a SQL script from the deployment directory."""
    root = sql_root.resolve()
    path = (root / script_name).resolve()

    if not path.is_relative_to(root):
        raise ValueError(f"Invalid SQL script path: {script_name}")

    if not path.is_file():
        raise FileNotFoundError(f"SQL script not found: {script_name}")

    content = path.read_text(encoding="utf-8-sig")

    if not content.strip():
        raise ValueError(f"Empty SQL script: {script_name}")

    return content


def calculate_checksum(content: str) -> str:
    """Calculate a stable SHA-256 checksum for a SQL template."""
    normalized = content.replace("\r\n", "\n").replace("\r", "\n")
    return sha256(normalized.encode("utf-8")).hexdigest()


def render_sql(content: str, cfg: Config) -> str:
    """Resolve environment-specific SQL template parameters."""
    validate_environment(cfg)

    return Template(content).substitute(
        catalog=cfg.catalog,
        account=cfg.account,
    )


def split_sql(content: str) -> tuple[str, ...]:
    """Split supported deployment scripts into SQL statements.

    Supports single-line comments and quoted SQL values.
    Block comments and procedural SQL are not supported.
    """
    statements = []
    buffer = []
    quote = None
    index = 0

    while index < len(content):
        char = content[index]

        if quote:
            buffer.append(char)

            if char == quote:
                if (
                    index + 1 < len(content)
                    and content[index + 1] == quote
                ):
                    buffer.append(content[index + 1])
                    index += 2
                    continue

                quote = None

        elif content[index:index + 2] == "--":
            end = content.find("\n", index)

            if end == -1:
                break

            buffer.append("\n")
            index = end + 1
            continue

        elif content[index:index + 2] == "/*":
            raise ValueError("Block comments are not supported")

        elif char in ("'", '"', "`"):
            quote = char
            buffer.append(char)

        elif char == ";":
            statement = "".join(buffer).strip()

            if statement:
                statements.append(statement)

            buffer = []

        else:
            buffer.append(char)

        index += 1

    if quote:
        raise ValueError("Unterminated SQL quoted value")

    statement = "".join(buffer).strip()

    if statement:
        statements.append(statement)

    return tuple(statements)


def execute_sql(spark, content: str) -> None:
    """Execute supported SQL statements sequentially."""
    for statement in split_sql(content):
        spark.sql(statement)


def migrations_for_phase(phase: str) -> tuple[Migration, ...]:
    """Return registered migrations in deterministic version order."""
    if phase not in ("pre_pipeline", "post_pipeline"):
        raise ValueError(f"Unsupported migration phase: {phase}")

    return tuple(
        sorted(
            (
                migration
                for migration in MIGRATIONS
                if migration.phase == phase
            ),
            key=lambda migration: migration.migration_id,
        )
    )


def migration_history_table(cfg: Config) -> str:
    """Return the fully qualified migration history table name."""
    return f"{cfg.catalog}.metadata.schema_migrations"


def migration_is_applied(
    spark,
    cfg: Config,
    migration: Migration,
    checksum: str,
) -> bool:
    """Check migration history and enforce checksum consistency."""
    from pyspark.sql import functions as F

    history = (
        spark.table(migration_history_table(cfg))
        .filter(
            (F.col("migration_id") == migration.migration_id)
            & (F.col("status") == "SUCCEEDED")
        )
        .select("checksum")
        .distinct()
        .collect()
    )

    if not history:
        return False

    if any(row.checksum != checksum for row in history):
        raise RuntimeError(
            f"Checksum mismatch for migration "
            f"{migration.migration_id}. "
            "Previously applied migrations must not be modified."
        )

    return True


def initialize_database(spark, cfg: Config, sql_root: Path) -> None:
    """Initialize required schemas and baseline metadata tables."""
    validate_environment(cfg)

    for script_name in BASELINE_SCRIPTS:
        content = load_sql(sql_root, script_name)
        execute_sql(spark, render_sql(content, cfg))

        print(f"Baseline verified: {script_name}")


def start_attempt(
    spark,
    cfg: Config,
    migration: Migration,
    checksum: str,
    git_commit: str,
    execution_id: str,
) -> None:
    """Record the beginning of a migration execution attempt."""
    history_table = migration_history_table(cfg)

    spark.sql(
        f"""
        INSERT INTO {history_table} (
            migration_id,
            script_name,
            checksum,
            status,
            started_at,
            completed_at,
            applied_by,
            git_commit,
            execution_id,
            error_message
        )
        VALUES (
            :migration_id,
            :script_name,
            :checksum,
            'STARTED',
            current_timestamp(),
            NULL,
            current_user(),
            :git_commit,
            :execution_id,
            NULL
        )
        """,
        args={
            "migration_id": migration.migration_id,
            "script_name": migration.script_name,
            "checksum": checksum,
            "git_commit": git_commit,
            "execution_id": execution_id,
        },
    )


def finish_attempt(
    spark,
    cfg: Config,
    execution_id: str,
    status: str,
    error_message: str | None = None,
) -> None:
    """Finalize an individual migration execution attempt."""
    if status not in ("SUCCEEDED", "FAILED"):
        raise ValueError(f"Invalid migration status: {status}")

    history_table = migration_history_table(cfg)

    spark.sql(
        f"""
        UPDATE {history_table}
        SET
            status = :status,
            completed_at = current_timestamp(),
            error_message = :error_message
        WHERE execution_id = :execution_id
          AND status = 'STARTED'
        """,
        args={
            "status": status,
            "error_message": error_message,
            "execution_id": execution_id,
        },
    )


def missing_audit_columns(
    existing: dict[str, str],
) -> dict[str, str]:
    """Identify missing audit columns and reject incompatible types."""
    normalized = {
        name.lower(): data_type.lower()
        for name, data_type in existing.items()
    }

    missing = {}

    for name, expected_type in AUDIT_COLUMNS.items():
        actual_type = normalized.get(name)

        if actual_type is None:
            missing[name] = expected_type

        elif actual_type != expected_type:
            raise RuntimeError(
                f"Incompatible audit column {name}: "
                f"expected {expected_type}, found {actual_type}"
            )

    return missing


def audit_schema(spark, cfg: Config) -> dict[str, str]:
    """Retrieve the current audit table schema."""
    table_name = f"{cfg.catalog}.metadata.audit_table"

    return {
        field.name: field.dataType.simpleString()
        for field in spark.table(table_name).schema.fields
    }


def reconcile_audit_schema(
    spark,
    cfg: Config,
    rendered_sql: str,
) -> None:
    """Apply only the audit schema changes that are required."""
    missing = missing_audit_columns(audit_schema(spark, cfg))

    if not missing:
        print("Audit migration already satisfied")

    elif missing == AUDIT_COLUMNS:
        execute_sql(spark, rendered_sql)

    else:
        columns = ", ".join(
            f"{name} {data_type}"
            for name, data_type in missing.items()
        )

        spark.sql(
            f"ALTER TABLE {cfg.catalog}.metadata.audit_table "
            f"ADD COLUMNS ({columns})"
        )

    verify_audit_schema(spark, cfg)


def verify_audit_schema(spark, cfg: Config) -> None:
    """Verify required audit columns after migration."""
    missing = missing_audit_columns(audit_schema(spark, cfg))

    if missing:
        raise RuntimeError(
            f"Audit migration incomplete: {list(missing)}"
        )


def verify_gold_location(spark, cfg: Config, name: str) -> None:
    """Verify the location, format and type of a Gold table."""
    table_name = f"{cfg.catalog}.aggregated.{name}"
    expected_location = cfg.path(
        "processed",
        f"incremental/{name}/delta",
    )

    detail = spark.sql(
        f"DESCRIBE DETAIL {table_name}"
    ).first()

    if detail is None:
        raise RuntimeError(f"Missing table metadata: {table_name}")

    actual_location = detail["location"].rstrip("/")

    if actual_location != expected_location.rstrip("/"):
        raise RuntimeError(
            f"Unexpected storage location for {table_name}"
        )

    if detail["format"].lower() != "delta":
        raise RuntimeError(
            f"Unexpected table format for {table_name}"
        )

    metadata = spark.catalog.getTable(table_name)

    if metadata.tableType.upper() != "EXTERNAL":
        raise RuntimeError(
            f"Expected an external table: {table_name}"
        )


def verify_gold_tables(spark, cfg: Config) -> None:
    """Verify all required Gold external tables."""
    for name in GOLD_TABLES:
        verify_gold_location(spark, cfg, name)


def register_gold_tables(
    spark,
    cfg: Config,
    rendered_sql: str,
) -> None:
    """Initialize and verify Gold external Delta tables."""
    all_tables_exist = all(
        spark.catalog.tableExists(
            f"{cfg.catalog}.aggregated.{name}"
        )
        for name in GOLD_TABLES
    )

    if not all_tables_exist:
        execute_sql(spark, rendered_sql)

    verify_gold_tables(spark, cfg)


def verify_dq_tables(spark, cfg: Config) -> None:
    """Verify DQ metadata table schemas, nullability and storage format."""
    validate_environment(cfg)

    nullable_columns = {
        "dq_rules": {"operator", "rule_value"},
        "dq_rule_results": set(),
        "dq_batch_rules": set(),
    }

    for name, expected_schema in DQ_TABLE_SCHEMAS.items():
        table_name = f"{cfg.catalog}.metadata.{name}"

        if not spark.catalog.tableExists(table_name):
            raise RuntimeError(
                f"Missing DQ metadata table: {table_name}"
            )

        fields = spark.table(table_name).schema.fields

        actual_schema = {
            field.name: field.dataType.simpleString()
            for field in fields
        }

        if actual_schema != expected_schema:
            raise RuntimeError(
                f"Incompatible DQ schema for {table_name}: "
                f"expected {expected_schema}, found {actual_schema}"
            )

        for field in fields:
            expected_nullable = field.name in nullable_columns[name]

            if field.nullable != expected_nullable:
                raise RuntimeError(
                    f"Incorrect nullability for "
                    f"{table_name}.{field.name}"
                )

        detail = spark.sql(
            f"DESCRIBE DETAIL {table_name}"
        ).first()

        if detail is None or detail["format"].lower() != "delta":
            raise RuntimeError(
                f"Expected Delta table: {table_name}"
            )

        metadata = spark.catalog.getTable(table_name)

        if metadata.tableType.upper() != "MANAGED":
            raise RuntimeError(
                f"Expected managed table: {table_name}"
            )

        print(f"DQ metadata table verified: {table_name}")


def verify_dq_seed_rules(
    spark,
    cfg: Config,
    require_initial_activation: bool = False,
) -> None:
    """Verify baseline DQ rule definitions and version integrity."""
    validate_environment(cfg)

    table_name = f"{cfg.catalog}.metadata.dq_rules"
    rows = spark.table(table_name).select(
        "rule_id",
        "rule_version",
        "dataset_name",
        "column_name",
        "rule_type",
        "operator",
        "rule_value",
        "is_active",
    ).collect()

    seen_versions = set()
    active_versions = {}
    baseline_rules = {}

    for row in rows:
        rule_id = row.rule_id
        version = row.rule_version

        if not rule_id or version is None or version < 1:
            raise RuntimeError(
                f"Invalid DQ rule identity: {rule_id}, {version}"
            )

        identity = (rule_id, version)

        if identity in seen_versions:
            raise RuntimeError(f"Duplicate DQ rule version: {identity}")

        seen_versions.add(identity)

        if row.is_active:
            if rule_id in active_versions:
                raise RuntimeError(
                    f"Multiple active versions for DQ rule: {rule_id}"
                )
            active_versions[rule_id] = version

        if version == 1 and rule_id in DQ_BASELINE_RULES:
            baseline_rules[rule_id] = (
                row.dataset_name,
                row.column_name,
                row.rule_type,
                row.operator,
                row.rule_value,
            )

    missing = set(DQ_BASELINE_RULES) - set(baseline_rules)

    if missing:
        raise RuntimeError(
            f"Missing baseline DQ rules: {sorted(missing)}"
        )

    for rule_id, expected in DQ_BASELINE_RULES.items():
        actual = baseline_rules[rule_id]

        if actual != expected:
            raise RuntimeError(
                f"Baseline DQ rule mismatch for {rule_id}: "
                f"expected {expected}, found {actual}"
            )

        if require_initial_activation:
            if active_versions.get(rule_id) != 1:
                raise RuntimeError(
                    f"Initial DQ rule version is not active: {rule_id}"
                )

    print(
        f"DQ baseline verified: {len(baseline_rules)} rules, "
        f"{len(seen_versions)} total rule versions, "
        f"{len(active_versions)} active rules"
    )


def verify_incremental_gold(spark, cfg: Config) -> None:
    """Verify incremental Gold migration postconditions."""
    validate_environment(cfg)
    name = f"{cfg.catalog}.aggregated.customer_revenue"
    if not spark.catalog.tableExists(name):
        raise RuntimeError(f"Missing Gold table: {name}")

    verify_gold_location(spark, cfg, "customer_revenue")
    expected = {
        "CustomerID": "int",
        "CustomerName": "string",
        "Revenue": "double",
    }
    actual = {
        field.name: field.dataType.simpleString()
        for field in spark.table(name).schema.fields
    }
    if actual != expected:
        raise RuntimeError(
            f"Incompatible Gold schema for {name}: "
            f"expected {expected}, found {actual}"
        )

    summary = f"{cfg.catalog}.aggregated.sales_summary"
    detail = spark.sql(f"DESCRIBE DETAIL {summary}").first()
    if detail is None:
        raise RuntimeError(f"Missing table metadata: {summary}")
    properties = detail["properties"] or {}
    enabled = properties.get("delta.enableChangeDataFeed", "false")
    if str(enabled).lower() != "true":
        raise RuntimeError(f"Change Data Feed is not enabled: {summary}")

    print(f"Incremental Gold verified: {name}, {summary}")


def verify_migration(
    spark,
    cfg: Config,
    migration: Migration,
) -> None:
    """Verify migration postconditions."""
    if migration.migration_id == "001_micro_batch_audit":
        verify_audit_schema(spark, cfg)

    elif migration.migration_id == "002_register_gold_external_tables":
        verify_gold_tables(spark, cfg)

    elif migration.migration_id == "003_create_dq_metadata_tables":
        verify_dq_tables(spark, cfg)

    elif migration.migration_id == "004_seed_dq_rules":
        verify_dq_seed_rules(spark, cfg)

    elif migration.migration_id == "005_enable_incremental_gold":
        verify_incremental_gold(spark, cfg)

    else:
        raise ValueError(
            f"Unsupported migration: {migration.migration_id}"
        )


def apply_migration(
    spark,
    cfg: Config,
    sql_root: Path,
    migration: Migration,
    git_commit: str,
) -> str:
    """Apply a registered migration with execution history."""
    validate_environment(cfg)

    if migration not in MIGRATIONS:
        raise ValueError(
            f"Unregistered migration: {migration.migration_id}"
        )

    content = load_sql(sql_root, migration.script_name)
    checksum = calculate_checksum(content)

    if migration_is_applied(spark, cfg, migration, checksum):
        verify_migration(spark, cfg, migration)

        print(f"Migration skipped: {migration.migration_id}")
        return "SKIPPED"

    rendered_sql = render_sql(content, cfg)
    execution_id = str(uuid4())

    start_attempt(
        spark,
        cfg,
        migration,
        checksum,
        git_commit,
        execution_id,
    )

    try:
        if migration.migration_id == "001_micro_batch_audit":
            reconcile_audit_schema(spark, cfg, rendered_sql)

        elif migration.migration_id == "002_register_gold_external_tables":
            register_gold_tables(spark, cfg, rendered_sql)

        elif migration.migration_id == "003_create_dq_metadata_tables":
            execute_sql(spark, rendered_sql)
            verify_dq_tables(spark, cfg)

        elif migration.migration_id == "004_seed_dq_rules":
            execute_sql(spark, rendered_sql)
            verify_dq_seed_rules(
                spark, cfg, require_initial_activation=True
            )

        elif migration.migration_id == "005_enable_incremental_gold":
            execute_sql(spark, rendered_sql)
            verify_incremental_gold(spark, cfg)

        else:
            raise ValueError(
                f"Unsupported migration: {migration.migration_id}"
            )

    except Exception as exc:
        try:
            finish_attempt(
                spark,
                cfg,
                execution_id,
                "FAILED",
                type(exc).__name__,
            )

        except Exception:
            print(
                "Unable to finalize failed migration history: "
                f"{execution_id}"
            )

        raise

    finish_attempt(
        spark,
        cfg,
        execution_id,
        "SUCCEEDED",
    )

    print(f"Migration succeeded: {migration.migration_id}")

    return "SUCCEEDED"


def run_migrations(
    spark,
    cfg: Config,
    sql_root: Path,
    phase: str,
    git_commit: str,
) -> dict[str, str]:
    """Execute database migrations for a deployment phase."""
    validate_environment(cfg)
    migrations = migrations_for_phase(phase)

    if phase == "pre_pipeline":
        initialize_database(spark, cfg, sql_root)

    results = {}

    for migration in migrations:
        results[migration.migration_id] = apply_migration(
            spark,
            cfg,
            sql_root,
            migration,
            git_commit,
        )

    return results
