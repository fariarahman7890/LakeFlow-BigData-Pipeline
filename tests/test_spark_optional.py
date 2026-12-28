import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from app.pipeline import generate,run_local
@unittest.skipUnless(os.environ.get("TEST_SPARK")=="1" and importlib.util.find_spec("pyspark"),"opt-in Spark runtime")
class SparkParity(unittest.TestCase):
    def test_generated_data_parity(self):
        from app.spark_pipeline import run_spark
        with tempfile.TemporaryDirectory() as d:
            p=Path(d); source=generate(p/"input.csv",500)
            self.assertEqual(run_local(source,p/"local"),run_spark(source,p/"spark"))
