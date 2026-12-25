"""Regression tests using the supplied inputs and the submitted Parquet snapshot."""
import unittest
from pathlib import Path

from pyspark.sql import functions as F

from clean_loader import load_clean
from spark_pipeline import delta, latest, process, session


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session("local[2]", 8)
        cls.root = Path("outputs/curated")
        cls.orders = load_clean(cls.spark, "outputs/batch2/clean")["orders"]
        cls.fact = cls.spark.read.parquet(str(cls.root / latest(cls.root)["snapshot"] / "fact"))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_restart_does_not_touch_published_files(self):
        def files():
            return {p: (p.stat().st_size, p.stat().st_mtime_ns)
                    for p in self.root.rglob("*") if p.is_file()}

        before = files()
        process(self.spark, Path("outputs"), self.root, "batch2")
        self.assertEqual(before, files())

    def test_changed_history_stops(self):
        replay = self.orders.where("order_line_id = 'L100000501'")
        with self.assertRaisesRegex(ValueError, "backfill"):
            delta(replay.withColumn("quantity", F.col("quantity") + 1), self.fact, "2026-12-24")

    def test_existing_key_with_new_date_stops(self):
        replay = self.orders.where("order_line_id = 'L100000501'")
        with self.assertRaisesRegex(ValueError, "reused"):
            delta(replay.withColumn("order_date", F.lit("2026-12-25").cast("date")),
                  self.fact, "2026-12-24")

    def test_wrong_sequence_stops(self):
        from tempfile import TemporaryDirectory
        with TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError, "batch1"):
            process(self.spark, Path("outputs"), Path(tmp), "batch2")


if __name__ == "__main__":
    unittest.main()
