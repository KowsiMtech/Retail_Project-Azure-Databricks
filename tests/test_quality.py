import unittest
from pyspark.sql import SparkSession, functions as F
from src.sample import generate
from src.quality import clean, transform, reconcile

class QualityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master('local[2]').appName('retail-sales-tests').getOrCreate()
    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
    def test_transform(self):
        raw = generate(self.spark)
        cleaned, summary, customers, products = transform(raw)
        self.assertEqual(summary.count(), 40)
        self.assertEqual(customers.count(), 3)
        self.assertEqual(products.count(), 20)
        self.assertEqual(summary.filter(F.col('TotalAmount') != F.col('Quantity') * F.col('Price')).count(), 0)
    def test_invalid_and_duplicate(self):
        df = generate(self.spark)['sales']
        bad = df.limit(1).withColumn('SaleID', F.lit(999)).withColumn('Quantity', F.lit(-1))
        self.assertEqual(clean('sales', df.union(df).union(bad)).count(), 40)
    def test_reconcile(self):
        df = generate(self.spark)['customers']
        self.assertEqual(reconcile(df, df), 20)
        with self.assertRaises(ValueError):
            reconcile(df, df.limit(1))
