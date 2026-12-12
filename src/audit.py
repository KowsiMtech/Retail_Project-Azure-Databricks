import logging
import re
from contextlib import contextmanager
from datetime import datetime, timezone

LOG = logging.getLogger("retail_sales_pipeline")
LOG.setLevel(logging.INFO)

if not LOG.handlers:
    LOG.addHandler(logging.StreamHandler())


MAX_ERROR_MESSAGE_LENGTH = 4000

SENSITIVE_PATTERNS = (
    re.compile(
        r"""(?i)(\b(?:client[_-]?secret|secret|password|"""
        r"""access[_-]?token|refresh[_-]?token|token|"""
        r"""account[._-]?key|AccountKey|SharedAccessSignature|sig)\b"""
        r"""\s*[:=]\s*)("[^"]*"|'[^']*'|[^\s,;&]+)"""
    ),
    re.compile(
        r"(?i)(\bBearer\s+)[A-Za-z0-9._~+/=-]+"
    ),
)


def sanitize_error_message(message):
    """Redact recognized credentials and limit audit message size."""

    for pattern in SENSITIVE_PATTERNS:
        message = pattern.sub(r"\1[REDACTED]", message)

    return message[:MAX_ERROR_MESSAGE_LENGTH]


def get_error_details(exc):
    """Extract normalized exception details for operational auditing."""

    error_type = type(exc).__name__
    error_code = None

    for method_name in ("getCondition", "getErrorClass"):
        method = getattr(exc, method_name, None)

        if not callable(method):
            continue

        try:
            code = method()

            if code:
                error_code = str(code)
                break

        except Exception:
            continue

    error_message = sanitize_error_message(str(exc))

    return error_type, error_code, error_message


def event(
    spark,
    cfg,
    run_id,
    name,
    status,
    dataset="",
    count=None,
    error_type="",
    error_code=None,
    error_message=None,
    micro_batch_id=None,
    query_id=None
):
    """Record pipeline execution events."""

    LOG.info(
        "run=%s stage=%s status=%s dataset=%s "
        "count=%s error_type=%s error_code=%s",
        run_id,
        name,
        status,
        dataset,
        count,
        error_type,
        error_code
    )

    records = [(
        run_id,
        name,
        status,
        dataset,
        count,
        error_type,
        datetime.now(timezone.utc),
        error_code,
        error_message,
        micro_batch_id,
        query_id
    )]

    schema = """
        run_id STRING,
        stage STRING,
        status STRING,
        dataset STRING,
        row_count LONG,
        error_type STRING,
        event_time TIMESTAMP,
        error_code STRING,
        error_message STRING,
        micro_batch_id LONG,
        query_id STRING
    """

    (
        spark.createDataFrame(records, schema)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(f"{cfg.catalog}.metadata.audit_table")
    )


def log_failure(spark, cfg, run_id, name, exc, dataset="", micro_batch_id=None, query_id=None, count=None):
    """Capture failure details without masking the original exception."""

    try:
        error_type, error_code, error_message = get_error_details(exc)
    except Exception:
        error_type, error_code, error_message = type(exc).__name__, None, "Exception details unavailable"

    LOG.error(
        "run=%s stage=%s dataset=%s error_type=%s error_code=%s",
        run_id,
        name,
        dataset,
        error_type,
        error_code
    )

    try:
        event(
            spark,
            cfg,
            run_id,
            name,
            "FAILED",
            dataset=dataset,
            error_type=error_type,
            error_code=error_code,
            error_message=error_message,
            micro_batch_id=micro_batch_id,
            query_id=query_id,
            count=count
        )

    except Exception as audit_error:
        LOG.error(
            "Audit unavailable: %s",
            type(audit_error).__name__
        )


@contextmanager
def stage(spark, dbutils, cfg, run_id, name):
    """Manage pipeline stage execution and audit logging."""

    try:
        event(spark, cfg, run_id, name, "STARTED")


        yield

        event(spark, cfg, run_id, name, "SUCCEEDED")

    except Exception as exc:
        log_failure(spark, cfg, run_id, name, exc)
        raise

    else:
        LOG.info(
            "run=%s stage=%s completed successfully",
            run_id,
            name
        )

    finally:
        LOG.info(
            "run=%s stage=%s execution finished",
            run_id,
            name
        )




@contextmanager
def micro_batch(spark, cfg, run_id, dataset, epoch, query_id, count):
    """Audit each transformation attempt; retries retain the logical batch identity."""
    stage_name = "02_transformation_micro_batch"
    details = dict(dataset=dataset, count=count, micro_batch_id=epoch, query_id=query_id)
    try:
        event(spark, cfg, run_id, stage_name, "STARTED", **details)
        yield
        event(spark, cfg, run_id, stage_name, "SUCCEEDED", **details)
    except Exception as exc:
        log_failure(spark, cfg, run_id, stage_name, exc, **details)
        raise
