from datetime import date, timedelta
from pyspark.sql.types import (StructType, StructField, IntegerType, StringType, DoubleType, DateType)


def schema(*fields):
    return StructType([StructField(name, kind(), True) for name, kind in fields])


SCHEMAS = {
    'customers': schema(('CustomerID', IntegerType), ('CustomerName', StringType), ('City', StringType), ('Email', StringType), ('RegistrationDate', DateType)),
    'products': schema(('ProductID', IntegerType), ('ProductName', StringType), ('Category', StringType), ('Price', DoubleType)),
    'sales': schema(('SaleID', IntegerType), ('CustomerID', IntegerType), ('ProductID', IntegerType), ('Quantity', IntegerType), ('SaleDate', DateType)),
}


def generate(spark):
    start = date(2026, 1, 1)
    rows = {
        'customers': [(i, f'Customer {i}', ['Calgary', 'Toronto', 'Vancouver'][i % 3], f'customer{i}@example.com', start + timedelta(days=i)) for i in range(1, 21)],
        'products': [(i, f'Product {i}', ['Home', 'Books', 'Electronics'][i % 3], float(i * 5)) for i in range(1, 21)],
        'sales': [(i, (i-1)%20+1, (i-1)%20+1, i%5+1, start+timedelta(days=30+i)) for i in range(1, 41)],
    }
    return {name: spark.createDataFrame(data, SCHEMAS[name]) for name, data in rows.items()}
