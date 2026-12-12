from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.autoloader import source_schema
from src.generator import generate_retail_data


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("RetailGeneratorTests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    yield session
    session.stop()


@pytest.fixture(scope="module")
def datasets(spark):
    return generate_retail_data(
        spark,
        customer_count=20,
        product_count=10,
        sales_count=50,
        seed=42,
    )


def test_record_counts(datasets):
    assert datasets["customers"].count() == 20
    assert datasets["products"].count() == 10
    assert datasets["sales"].count() == 50


@pytest.mark.parametrize(
    "name",
    ["customers", "products", "sales"],
)
def test_schema_compatibility(datasets, name):
    actual = datasets[name].schema
    expected = source_schema(name)

    assert actual.fieldNames() == expected.fieldNames()

    assert [
        field.dataType for field in actual.fields
    ] == [
        field.dataType for field in expected.fields
    ]


@pytest.mark.parametrize(
    "name,key",
    [
        ("customers", "CustomerID"),
        ("products", "ProductID"),
        ("sales", "SaleID"),
    ],
)
def test_primary_key_uniqueness(datasets, name, key):
    df = datasets[name]

    assert df.count() == df.select(key).distinct().count()
    assert df.filter(F.col(key).isNull()).count() == 0


def test_foreign_key_integrity(datasets):
    sales = datasets["sales"]

    assert sales.join(
        datasets["customers"],
        "CustomerID",
        "left_anti",
    ).count() == 0

    assert sales.join(
        datasets["products"],
        "ProductID",
        "left_anti",
    ).count() == 0


def test_data_quality(datasets):
    assert datasets["products"].filter(
        F.col("Price").isNull() | (F.col("Price") <= 0)
    ).count() == 0

    assert datasets["sales"].filter(
        F.col("Quantity").isNull() | (F.col("Quantity") <= 0)
    ).count() == 0

    assert datasets["customers"].filter(
        F.col("Email").isNull()
        | ~F.col("Email").rlike(
            r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
        )
    ).count() == 0


def test_event_metadata(datasets):
    for df in datasets.values():
        assert df.filter(
            F.col("UpdatedAt").isNull()
        ).count() == 0

        assert df.filter(
            F.col("BatchID").isNotNull()
        ).count() == 0


def test_reproducibility(spark, datasets):
    regenerated = generate_retail_data(
        spark,
        customer_count=20,
        product_count=10,
        sales_count=50,
        seed=42,
    )

    for name, df in datasets.items():
        assert df.exceptAll(regenerated[name]).count() == 0
        assert regenerated[name].exceptAll(df).count() == 0


@pytest.mark.parametrize(
    "parameters",
    [
        {"customer_count": 0},
        {"product_count": -1},
        {"sales_count": 0},
        {"customer_start_id": 0},
        {"product_start_id": -1},
        {"sale_start_id": 0},
    ],
)
def test_invalid_configuration(spark, parameters):
    with pytest.raises(ValueError):
        generate_retail_data(spark, **parameters)


def test_temporal_integrity(datasets):
    sales = datasets["sales"]

    for name, key in [
        ("customers", "CustomerID"),
        ("products", "ProductID"),
    ]:
        dimensions = datasets[name].select(
            key,
            F.col("UpdatedAt").alias("EffectiveFrom"),
        )

        unmatched = sales.alias("s").join(
            dimensions.alias("d"),
            (
                F.col(f"s.{key}") == F.col(f"d.{key}")
            ) & (
                F.col("s.SaleDate") >= F.col("d.EffectiveFrom")
            ),
            "left_anti",
        )

        assert unmatched.count() == 0

    assert sales.filter(
        F.col("SaleDate") > F.to_date("UpdatedAt")
    ).count() == 0


def test_custom_updated_at(spark):
    custom_time = datetime(2026, 6, 15, 12, 0)

    datasets = generate_retail_data(
        spark,
        customer_count=5,
        product_count=5,
        sales_count=10,
        reference_date=date(2026, 6, 1),
        updated_at=custom_time,
    )

    assert datasets["sales"].filter(
        F.col("UpdatedAt") != F.lit(custom_time)
    ).count() == 0

    for name in ["customers", "products"]:
        assert datasets[name].filter(
            F.to_date("UpdatedAt") != F.lit(date(2026, 5, 2))
        ).count() == 0


def test_invalid_updated_at(spark):
    with pytest.raises(
        ValueError,
        match="UpdatedAt cannot precede the reference date",
    ):
        generate_retail_data(
            spark,
            reference_date=date(2026, 1, 1),
            updated_at=datetime(2025, 12, 31),
        )