"""Configurable synthetic retail data generation."""

from datetime import date, datetime, timedelta

from faker import Faker
from pyspark.sql import functions as F

from src.sample import SCHEMAS


def generate_retail_data(
    spark,
    customer_count=100,
    product_count=50,
    sales_count=1000,
    seed=42,
    customer_start_id=10000,
    product_start_id=10000,
    sale_start_id=10000,
    reference_date=date(2026, 1, 1),
    updated_at=None,
):
    """Generate reproducible retail datasets for source publishing."""

    if min(customer_count, product_count, sales_count) <= 0:
        raise ValueError("Record counts must be positive")

    if min(customer_start_id, product_start_id, sale_start_id) <= 0:
        raise ValueError("Starting IDs must be positive")

    # Resolve transaction and dimension event timestamps.
    reference_time = datetime.combine(
        reference_date,
        datetime.min.time(),
    )

    event_time = updated_at or reference_time

    if event_time < reference_time:
        raise ValueError(
            "UpdatedAt cannot precede the reference date"
        )

    dimension_event_time = datetime.combine(
        reference_date - timedelta(days=30),
        datetime.min.time(),
    )

    fake = Faker("en_CA")
    fake.seed_instance(seed)

    # Customer master data
    customer_rows = [
        (
            customer_id,
            fake.name(),
            fake.city(),
            f"customer{customer_id}@example.com",
            reference_date - timedelta(
                days=fake.random_int(min=30, max=730)
            ),
        )
        for customer_id in range(
            customer_start_id,
            customer_start_id + customer_count,
        )
    ]

    customers = spark.createDataFrame(
        customer_rows,
        SCHEMAS["customers"],
    )

    # Product master data
    categories = F.array(
        F.lit("Electronics"),
        F.lit("Home"),
        F.lit("Books"),
        F.lit("Clothing"),
        F.lit("Sports"),
    )

    products = spark.range(product_count).select(
        (F.col("id") + product_start_id)
        .cast("int")
        .alias("ProductID"),

        F.concat(
            F.lit("Product "),
            (F.col("id") + product_start_id).cast("string"),
        ).alias("ProductName"),

        F.element_at(
            categories,
            (F.pmod(F.col("id"), F.lit(5)) + 1).cast("int"),
        ).alias("Category"),

        F.round(
            F.rand(seed) * 495 + 5, 2
        ).cast("double").alias("Price"),
    )

    # Distributed sales transaction generation
    sales = spark.range(sales_count).select(
        (F.col("id") + sale_start_id)
        .cast("int")
        .alias("SaleID"),

        (
            F.floor(F.rand(seed + 1) * customer_count)
            + customer_start_id
        ).cast("int").alias("CustomerID"),

        (
            F.floor(F.rand(seed + 2) * product_count)
            + product_start_id
        ).cast("int").alias("ProductID"),

        (
            F.floor(F.rand(seed + 3) * 5) + 1
        ).cast("int").alias("Quantity"),

        F.date_sub(
            F.lit(reference_date),
            F.floor(F.rand(seed + 4) * 30).cast("int"),
        ).alias("SaleDate"),
    )

    datasets = {
        "customers": customers,
        "products": products,
        "sales": sales,
    }

    return {
        name: (
            df.select(*SCHEMAS[name].fieldNames())
            .withColumn(
                "UpdatedAt",
                F.lit(
                    event_time
                    if name == "sales"
                    else dimension_event_time
                ).cast("timestamp"),
            )
            .withColumn(
                "BatchID",
                F.lit(None).cast("long"),
            )
        )
        for name, df in datasets.items()
    }