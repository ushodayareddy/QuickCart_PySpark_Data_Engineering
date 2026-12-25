"""M7 physical plans and runtimes, plus an isolated T08 append failure."""
import argparse
import io
import json
import statistics
import tempfile
import time
from contextlib import redirect_stdout
from pathlib import Path

from pyspark.sql import functions as F

from clean_loader import load_clean
from spark_pipeline import check_snapshot, latest, require, session


def benchmark(spark, fact, products, evidence, repeats=6):
    # Fix the join strategies for a controlled comparison, even on small files.
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    lookup = products.select("product_id", "category")
    require(lookup.count() == lookup.select("product_id").distinct().count() <= 10000,
            "Lookup must be small and unique")
    sales = fact.where("order_month = '2026-12'").select("product_id", "net_sales")
    queries = {
        name: sales.join(lookup.hint(hint), "product_id", "left")
        .groupBy("category").agg(F.sum("net_sales").alias("revenue"))
        for name, hint in [("merge", "merge"), ("broadcast", "broadcast")]
    }
    # The integrated fact already contains the category at sale time.
    queries["curated"] = (fact.where("order_month = '2026-12'").groupBy("category")
                          .agg(F.sum("net_sales").alias("revenue")))
    samples = {name: [] for name in queries}
    result = None
    for name, df in queries.items():
        plan = io.StringIO()
        with redirect_stdout(plan):
            df.explain(mode="formatted")
        text = plan.getvalue()
        operator = {"merge": "SortMergeJoin", "broadcast": "BroadcastHashJoin",
                    "curated": "HashAggregate"}[name]
        if name == "curated":
            require("Join" not in text, "Unexpected join on the curated path")
        require(operator in text, f"Missing {operator}")
        (evidence / f"{name}_plan.txt").write_text("\n".join(line.rstrip() for line in text.replace(str(Path.cwd()), "<repo>").splitlines()).rstrip() + "\n")
        print(name, operator, "|", next(line for line in text.splitlines() if "PartitionFilters" in line))
        rows = sorted(df.collect())  # warm both paths before timing
        if result is None:
            result = rows
        require(rows == result, "Warm-up mismatch")
    for trial in range(repeats):
        order = list(queries)
        offset = trial % len(order)
        for name in order[offset:] + order[:offset]:
            start = time.perf_counter()
            rows = queries[name].collect()
            samples[name].append(round((time.perf_counter() - start) * 1000, 2))
            require(sorted(rows) == result, "Benchmark results differ")
    medians = {name: statistics.median(times) for name, times in samples.items()}
    improvement = 100 * (1 - medians["curated"] / medians["merge"])
    print("December category totals", result)
    print("Elapsed ms", samples)
    print("Median ms", medians)
    print(f"Curated vs merge runtime reduction {improvement:.1f}% | all category results identical")
    (evidence / "benchmark.json").write_text(json.dumps(
        dict(spark=spark.version, master=spark.sparkContext.master, aqe=False,
             elapsed_ms=samples, median_ms=medians, reduction_pct=round(improvement, 1),
             result=[row.asDict() for row in result]), default=str, indent=2) + "\n")


def reproduce(spark, inputs, fact):
    def summary(df):
        return df.agg(F.count("*").alias("lines"), F.countDistinct("order_line_id").alias("keys"),
                      F.sum("net_sales").alias("net")).first()

    def read(batch):
        return load_clean(spark, inputs / batch / "clean")["orders"].selectExpr(
            "order_line_id", "quantity * unit_price - discount as net_sales")

    # Reproduce both the historic replay and a blind retry against disposable storage.
    with tempfile.TemporaryDirectory() as scratch:
        path = str(Path(scratch) / "unsafe")
        for name in ["batch1", "batch2", "batch2"]:
            read(name).write.mode("append").parquet(path)
            row = summary(spark.read.parquet(path))
            print(f"T08 append {name} | {row.lines} rows | {row.lines - row.keys} extra | {row.net} sales")
        safe = summary(fact)
        require(row.lines > row.keys == safe.lines == safe.keys, "T08 reproduction failed")
        print(f"T08 published     | {safe.lines} rows | 0 extra | {safe.net} sales")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, default=Path("outputs"))
    parser.add_argument("--output", type=Path, default=Path("local_outputs/curated"))
    parser.add_argument("--evidence", type=Path, default=Path("local_outputs/evidence"))
    args = parser.parse_args()
    args.evidence.mkdir(exist_ok=True, parents=True)
    spark = session("local[2]", 8)
    try:
        print("Spark", spark.version, "| local[2] | 8 shuffle partitions | 1 warm-up + 6 rotating trials")
        fact = check_snapshot(spark, args.output, latest(args.output))
        products = load_clean(spark, args.inputs / "batch2" / "clean")["products"]
        benchmark(spark, fact, products, args.evidence)
        reproduce(spark, args.inputs, fact)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
