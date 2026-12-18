"""Native Delta Change Data Feed processing for the Gold layer."""

from pyspark.sql import functions as F

from src.incremental import replace, table
from src.quality import reconcile
from src.scd import historical_summary, synchronize


CDF_SOURCES = {
    "sales": "SaleID",
    "customers_history": "CustomerID",
    "products_history": "ProductID",
}

REPORT_SOURCE = "sales_summary"

REPORT_TARGETS = (
    "sales_summary",
    "customer_revenue",
    "top_customers",
    "top_products",
)


def ensure_cdf(spark, cfg):
    """Ensure CDF is enabled on required source tables."""

    if cfg.catalog not in (
        "retail_sales_v2_dev",
        "retail_sales_v2_prod",
    ):
        raise ValueError(
            f"Unsupported catalog: {cfg.catalog}"
        )

    targets = [
        cfg.table(name)
        for name in CDF_SOURCES
    ]

    targets.append(
        table(cfg, "aggregated", REPORT_SOURCE)
    )

    for target in targets:
        if not spark.catalog.tableExists(target):
            raise RuntimeError(
                f"Missing CDF source: {target}"
            )

        properties = (
            spark.sql(f"DESCRIBE DETAIL {target}")
            .select("properties")
            .first()["properties"]
        ) or {}

        if properties.get(
            "delta.enableChangeDataFeed", "false"
        ).lower() != "true":
            spark.sql(
                f"ALTER TABLE {target} "
                "SET TBLPROPERTIES "
                "('delta.enableChangeDataFeed' = 'true')"
            )


def read_cdf(spark, cfg, name):
    """Read native Delta Change Data Feed."""

    if name in CDF_SOURCES:
        source = cfg.table(name)

    elif name == REPORT_SOURCE:
        source = table(cfg, "aggregated", name)

    else:
        raise ValueError(
            f"Unsupported CDF source: {name}"
        )

    return (
        spark.readStream
        .format("delta")
        .option("readChangeFeed", "true")
        .table(source)
    )


def checkpoint_path(cfg, name):
    """Return an environment-specific Gold checkpoint."""

    if (
        name not in CDF_SOURCES
        and name != REPORT_SOURCE
    ):
        raise ValueError(
            f"Unsupported CDF source: {name}"
        )

    return cfg.path(
        "raw",
        f"autoloader/gold/{name}",
    )


def affected_sale_ids(spark, cfg, changes, name):
    """Identify sales affected by fact or dimension changes."""

    if name not in CDF_SOURCES:
        raise ValueError(
            f"Unsupported Silver CDF source: {name}"
        )

    key = CDF_SOURCES[name]

    changed_keys = (
        changes.select(key)
        .filter(F.col(key).isNotNull())
        .distinct()
    )

    if name == "sales":
        return changed_keys

    return (
        spark.table(cfg.table("sales"))
        .join(changed_keys, key, "left_semi")
        .select("SaleID")
        .distinct()
    )


def process_cdf(spark, cfg, name, handler):
    """Process available changes using a native checkpoint."""

    query = (
        read_cdf(spark, cfg, name)
        .writeStream
        .foreachBatch(handler)
        .option(
            "checkpointLocation",
            checkpoint_path(cfg, name),
        )
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()


def validate_unique(df, identity, label):
    """Reject null identities and duplicate business records."""

    null_condition = F.lit(False)

    for column in identity:
        null_condition = (
            null_condition
            | F.col(column).isNull()
        )

    if not df.filter(null_condition).isEmpty():
        raise ValueError(
            f"Null identity detected: {label}"
        )

    duplicates = (
        df.groupBy(*identity)
        .count()
        .filter(F.col("count") > 1)
    )

    if not duplicates.isEmpty():
        raise ValueError(
            f"Duplicate identity detected: {label}"
        )


def validate_affected(
    spark,
    expected,
    target,
    affected,
    key,
):
    """Reconcile persisted records for affected keys only."""

    actual = (
        spark.table(target)
        .join(
            affected.select(key).distinct(),
            key,
            "left_semi",
        )
    )

    try:
        reconcile(expected, actual)

    except ValueError as exc:
        raise ValueError(
            f"Affected-key validation failed: {target}"
        ) from exc


def synchronize_validated(
    spark,
    desired,
    target,
    affected,
    key,
    identity,
):
    """Validate desired records, synchronize and reconcile."""

    desired = desired.persist()

    try:
        validate_unique(
            desired,
            identity,
            target,
        )

        synchronize(
            spark,
            desired,
            target,
            affected,
            key,
            identity,
        )

        validate_affected(
            spark,
            desired,
            target,
            affected,
            key,
        )

    finally:
        desired.unpersist()


def validate_sales_coverage(
    sales,
    summary,
    pending,
):
    """Ensure affected sales appear exactly once in either output."""

    expected = sales.select("SaleID")

    actual = (
        summary.select("SaleID")
        .unionByName(
            pending.select("SaleID")
        )
    )

    validate_unique(
        expected,
        ["SaleID"],
        "affected Silver sales",
    )

    try:
        reconcile(expected, actual)

    except ValueError as exc:
        raise ValueError(
            "Affected sales coverage validation failed"
        ) from exc


def synchronize_sales(spark, cfg, affected):
    """Recalculate and validate affected Gold sales."""

    affected = (
        affected.select("SaleID")
        .distinct()
        .persist()
    )

    try:
        if affected.isEmpty():
            return

        sales = (
            spark.table(cfg.table("sales"))
            .drop("UpdatedAt")
            .join(affected, "SaleID", "left_semi")
        )

        customers = spark.table(
            cfg.table("customers_history")
        )

        products = spark.table(
            cfg.table("products_history")
        )

        summary = historical_summary(
            sales,
            customers,
            products,
        ).persist()

        try:
            pending = sales.join(
                summary.select("SaleID"),
                "SaleID",
                "left_anti",
            )

            validate_sales_coverage(
                sales,
                summary,
                pending,
            )

            synchronize_validated(
                spark,
                summary,
                table(
                    cfg,
                    "aggregated",
                    "sales_summary",
                ),
                affected,
                "SaleID",
                ["SaleID"],
            )

            synchronize_validated(
                spark,
                pending,
                table(
                    cfg,
                    "quarantine",
                    "pending_sales",
                ),
                affected,
                "SaleID",
                ["SaleID"],
            )

        finally:
            summary.unpersist()

    finally:
        affected.unpersist()


def initialize_gold(spark, cfg):
    """Ensure migrated Gold targets exist."""

    for name in REPORT_TARGETS:
        target = table(
            cfg,
            "aggregated",
            name,
        )

        if not spark.catalog.tableExists(target):
            raise RuntimeError(
                f"Missing migrated Gold table: {target}"
            )

    pending_target = table(
        cfg,
        "quarantine",
        "pending_sales",
    )

    if not spark.catalog.tableExists(pending_target):
        empty_sales = (
            spark.table(cfg.table("sales"))
            .drop("UpdatedAt")
            .limit(0)
        )

        replace(empty_sales, pending_target)


def reconcile_deleted_sales(spark, cfg):
    """Remove stale Gold records absent from Silver sales."""

    sales_ids = (
        spark.table(cfg.table("sales"))
        .select("SaleID")
    )

    summary_ids = (
        spark.table(
            table(cfg, "aggregated", "sales_summary")
        )
        .select("SaleID")
    )

    pending_ids = (
        spark.table(
            table(cfg, "quarantine", "pending_sales")
        )
        .select("SaleID")
    )

    obsolete = (
        summary_ids.unionByName(pending_ids)
        .distinct()
        .join(sales_ids, "SaleID", "left_anti")
    )

    synchronize_sales(spark, cfg, obsolete)


def affected_report_keys(changes, key):
    """Extract affected business keys from all CDF event types."""

    if key not in ("CustomerID", "ProductID"):
        raise ValueError(
            f"Unsupported reporting key: {key}"
        )

    return (
        changes.select(key)
        .filter(F.col(key).isNotNull())
        .distinct()
    )


def synchronize_customer_revenue(
    spark,
    cfg,
    affected,
):
    """Recalculate and validate revenue for affected customers."""

    affected = (
        affected.select("CustomerID")
        .distinct()
        .persist()
    )

    try:
        if affected.isEmpty():
            return

        summary = spark.table(
            table(
                cfg,
                "aggregated",
                "sales_summary",
            )
        )

        desired = (
            summary.join(
                affected,
                "CustomerID",
                "left_semi",
            )
            .groupBy(
                "CustomerID",
                "CustomerName",
            )
            .agg(
                F.sum("TotalAmount").alias("Revenue")
            )
        )

        synchronize_validated(
            spark,
            desired,
            table(
                cfg,
                "aggregated",
                "customer_revenue",
            ),
            affected,
            "CustomerID",
            [
                "CustomerID",
                "CustomerName",
            ],
        )

    finally:
        affected.unpersist()


def synchronize_product_revenue(
    spark,
    cfg,
    affected,
):
    """Recalculate and validate metrics for affected products."""

    affected = (
        affected.select("ProductID")
        .distinct()
        .persist()
    )

    try:
        if affected.isEmpty():
            return

        summary = spark.table(
            table(
                cfg,
                "aggregated",
                "sales_summary",
            )
        )

        desired = (
            summary.join(
                affected,
                "ProductID",
                "left_semi",
            )
            .groupBy(
                "ProductID",
                "ProductName",
            )
            .agg(
                F.sum("Quantity").alias("UnitsSold"),
                F.sum("TotalAmount").alias("Revenue"),
            )
        )

        synchronize_validated(
            spark,
            desired,
            table(
                cfg,
                "aggregated",
                "top_products",
            ),
            affected,
            "ProductID",
            [
                "ProductID",
                "ProductName",
            ],
        )

    finally:
        affected.unpersist()


def synchronize_report_batch(
    spark,
    cfg,
    changes,
):
    """Process customer and product changes from Gold CDF."""

    changes = changes.persist()

    try:
        if changes.isEmpty():
            return

        customers = affected_report_keys(
            changes,
            "CustomerID",
        )

        products = affected_report_keys(
            changes,
            "ProductID",
        )

        synchronize_customer_revenue(
            spark,
            cfg,
            customers,
        )

        synchronize_product_revenue(
            spark,
            cfg,
            products,
        )

    finally:
        changes.unpersist()


def reconcile_deleted_report_keys(spark, cfg):
    """Remove obsolete reporting groups absent from Gold sales."""

    summary = spark.table(
        table(
            cfg,
            "aggregated",
            "sales_summary",
        )
    )

    customers = spark.table(
        table(
            cfg,
            "aggregated",
            "customer_revenue",
        )
    )

    products = spark.table(
        table(
            cfg,
            "aggregated",
            "top_products",
        )
    )

    obsolete_customers = (
        customers.select("CustomerID")
        .distinct()
        .join(
            summary.select("CustomerID").distinct(),
            "CustomerID",
            "left_anti",
        )
    )

    obsolete_products = (
        products.select("ProductID")
        .distinct()
        .join(
            summary.select("ProductID").distinct(),
            "ProductID",
            "left_anti",
        )
    )

    synchronize_customer_revenue(
        spark,
        cfg,
        obsolete_customers,
    )

    synchronize_product_revenue(
        spark,
        cfg,
        obsolete_products,
    )


def refresh_top_customers(spark, cfg):
    """Derive and validate global Top 3 customer ranking."""

    revenue = spark.table(
        table(
            cfg,
            "aggregated",
            "customer_revenue",
        )
    )

    top_customers = (
        revenue.orderBy(
            F.desc("Revenue"),
            F.asc("CustomerID"),
            F.asc("CustomerName"),
        )
        .limit(3)
        .persist()
    )

    target = table(
        cfg,
        "aggregated",
        "top_customers",
    )

    try:
        validate_unique(
            top_customers,
            ["CustomerID", "CustomerName"],
            target,
        )

        (
            top_customers.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target)
        )

        reconcile(
            top_customers,
            spark.table(target),
        )

    finally:
        top_customers.unpersist()


def run_incremental_reports(spark, cfg):
    """Process downstream reporting changes using Gold CDF."""

    def handler(changes, batch_id):
        synchronize_report_batch(
            changes.sparkSession,
            cfg,
            changes,
        )

    process_cdf(
        spark,
        cfg,
        REPORT_SOURCE,
        handler,
    )

    reconcile_deleted_report_keys(
        spark,
        cfg,
    )

    refresh_top_customers(
        spark,
        cfg,
    )


def run_incremental_gold(spark, cfg):
    """Execute Silver-to-Gold and Gold reporting CDF processing."""

    ensure_cdf(spark, cfg)
    initialize_gold(spark, cfg)

    for name in CDF_SOURCES:

        def handler(changes, batch_id, source=name):
            session = changes.sparkSession

            affected = affected_sale_ids(
                session,
                cfg,
                changes,
                source,
            )

            synchronize_sales(
                session,
                cfg,
                affected,
            )

        process_cdf(
            spark,
            cfg,
            name,
            handler,
        )

    reconcile_deleted_sales(
        spark,
        cfg,
    )

    run_incremental_reports(
        spark,
        cfg,
    )