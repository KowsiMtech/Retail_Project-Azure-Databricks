from pyspark.sql import functions as F
from src.sample import SCHEMAS


def signature(df):
    return [(f.name, f.dataType.simpleString()) for f in df.schema.fields]


def reconcile(expected, actual):
    if sorted(signature(expected)) != sorted(signature(actual)):
        raise ValueError('Schema mismatch')
    actual = actual.select(*expected.columns)
    left, right = expected.count(), actual.count()
    if left != right or expected.exceptAll(actual).limit(1).count() or actual.exceptAll(expected).limit(1).count():
        raise ValueError('Dataset reconciliation failed')
    return right


def clean(name, df):
    fields = SCHEMAS[name].fields
    typed = df.select(*[F.expr(f'try_cast(`{f.name}` as {f.dataType.simpleString()})').alias(f.name) for f in fields])
    for field in fields:
        if field.dataType.simpleString() == 'string':
            typed = typed.withColumn(field.name, F.trim(F.col(field.name)))
            typed = typed.filter(F.length(F.col(field.name)) > 0)
    typed = typed.dropna().dropDuplicates()
    key = fields[0].name
    typed = typed.filter(F.col(key) > 0)
    if name == 'customers':
        typed = typed.filter(F.col('Email').rlike(r'^[^@ ]+@[^@ ]+\.[^@ ]+$'))
    elif name == 'products':
        typed = typed.filter((F.col('Price') > 0) & ~F.isnan('Price') & (F.col('Price') < float('inf')))
    else:
        typed = typed.filter((F.col('Quantity') > 0) & (F.col('CustomerID') > 0) & (F.col('ProductID') > 0))
    # Reject all conflicting records for a primary key, rather than selecting arbitrarily.
    unique = typed.groupBy(key).count().filter('count = 1').select(key)
    return typed.join(unique, key, 'left_semi')


def transform(raw):
    customers, products, sales = [clean(n, raw[n]) for n in ('customers', 'products', 'sales')]
    sales = sales.join(customers.select('CustomerID'), 'CustomerID', 'left_semi').join(products.select('ProductID'), 'ProductID', 'left_semi')
    summary = sales.join(customers, 'CustomerID').join(products, 'ProductID').withColumn('TotalAmount', F.round(F.col('Quantity') * F.col('Price'), 2))
    top_customers = summary.groupBy('CustomerID', 'CustomerName').agg(F.sum('TotalAmount').alias('Revenue')).orderBy(F.desc('Revenue'), 'CustomerID').limit(3)
    top_products = summary.groupBy('ProductID', 'ProductName').agg(F.sum('Quantity').alias('UnitsSold'), F.sum('TotalAmount').alias('Revenue')).orderBy(F.desc('UnitsSold'), 'ProductID')
    return {'customers': customers, 'products': products, 'sales': sales}, summary, top_customers, top_products
