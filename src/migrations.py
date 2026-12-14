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