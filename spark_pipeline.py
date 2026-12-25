"""QuickCart M6–9 / A2. Local, single-writer snapshots of the supplied clean batches."""
import argparse
import hashlib
import json
import logging
import time
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

from analytics import build_reports
from clean_loader import load_clean
from integration import build_fact

LOG = logging.getLogger("quickcart")
KEY = "order_line_id"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def session(master, partitions):
    spark = (SparkSession.builder.appName("QuickCart | Shreya | Incremental pipeline")
             .master(master).config("spark.sql.shuffle.partitions", partitions)
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def fingerprint(folder):
    digest = hashlib.sha256()
    for file in sorted(folder.glob("*.csv")):
        digest.update(file.name.encode())
        with file.open("rb") as stream:
            digest.update(hashlib.file_digest(stream, "sha256").digest())
    return digest.hexdigest()


def controls(df):
    row = df.agg(F.count("*").alias("lines"), F.countDistinct(KEY).alias("keys"),
                 F.sum("net_sales").alias("net"), F.max("order_date").alias("high"),
                 F.count("net_sales").alias("priced"), F.count("order_date").alias("dated")).first()
    require(row.lines == row.keys == row.priced == row.dated, f"Invalid order lines: {row}")
    return dict(lines=row.lines, net=str(row.net or Decimal("0.00")), watermark=str(row.high))


def latest(root):
    path = root / "current.json"
    return json.loads(path.read_text()) if path.exists() else None


def check_snapshot(spark, root, state):
    folder = root / state["snapshot"]
    fact = spark.read.parquet(str(folder / "fact"))
    for name in state["report_rows"]:
        require(any((folder / "reports" / name).glob("*.parquet")), f"Missing report: {name}")
    require(dict(fact.dtypes) == state["schema"], "Stored schema mismatch")
    require(controls(fact) == state["controls"], "Stored fact controls failed")
    return fact


def delta(orders, previous, watermark):
    """Accept strictly newer lines. A historical record must be an exact replay."""
    if previous is None:
        return orders, []
    old = orders.where(F.col("order_date") <= F.lit(watermark).cast("date"))
    conflicts = old.exceptAll(previous.select(*orders.columns))
    require(not conflicts.take(1), "Late or changed historical line requires a backfill")
    newer = orders.where(F.col("order_date") > F.lit(watermark).cast("date"))
    require(not newer.join(previous.select(KEY), KEY, "left_semi").take(1),
            "A prior line key was reused on a newer date")
    replay = old.select(KEY, "order_date", (F.col("quantity") * F.col("unit_price")
                                           - F.col("discount")).alias("net_sales"))
    return newer, [r.asDict() for r in replay.collect()]


def write_reports(spark, folder, fact, clean, expected):
    counts = {}
    for name, frame in build_reports(fact, clean).items():
        path = str(folder / "reports" / name)
        # These summaries are small, unlike the order-line table.
        frame.coalesce(1).write.parquet(path)
        saved = spark.read.parquet(path)
        require(saved.dtypes == frame.dtypes, f"Report schema mismatch: {name}")
        counts[name] = saved.count()
        if name in ("daily_revenue", "monthly_revenue", "category_revenue", "channel_revenue"):
            require(saved.agg(F.sum("net_sales")).first()[0] == expected, f"Revenue: {name}")
    LOG.info("Read back %d Parquet reports | rows %s", len(counts), counts)
    return counts


def process(spark, inputs, root, batch):
    start = time.perf_counter()
    state = latest(root)
    history = state["batches"] if state else {}
    clean_path = inputs / batch / "clean"
    signature = fingerprint(clean_path)
    previous = check_snapshot(spark, root, state) if state else None
    if batch in history:
        require(signature == history[batch]["sha256"], "Committed batch content changed")
        LOG.info("SKIP %s | checkpoint matched | 0 writes | read-back %s", batch, state["controls"])
        return
    require(batch == ("batch2" if state else "batch1"), "Run batch1 before batch2")
    clean = load_clean(spark, clean_path)
    orders = clean["orders"].cache()
    incoming = controls(orders.withColumn("net_sales", F.expr("quantity * unit_price - discount")))
    prior = state["controls"] if state else dict(lines=0, net="0.00", watermark=None)
    fresh, replay = delta(orders, previous, prior["watermark"])
    LOG.info("%s accepted %s | prior watermark %s | replay %s", batch, incoming, prior["watermark"], replay)
    _, joined = build_fact({**clean, "orders": fresh})
    joined = joined.cache()
    added = controls(joined)
    require(added["lines"] + len(replay) == incoming["lines"], "Join changed line count")
    require(Decimal(added["net"]) + sum(r["net_sales"] for r in replay) == Decimal(incoming["net"]),
            "Join changed revenue")
    LOG.info("%s joined new lines %s", batch, added)
    if previous is not None:
        # Only order facts are incremental. Reports need all payment/delivery attempts.
        baseline = inputs / "batch1" / "clean"
        require(fingerprint(baseline) == history["batch1"]["sha256"], "Baseline changed")
        first = load_clean(spark, baseline)
        for table in ("payments", "deliveries"):
            clean[table] = first[table].unionByName(clean[table])
        combined = previous.unionByName(joined)
    else:
        combined = joined

    # The reader follows one atomic pointer. Failed writes remain invisible.
    snapshot = f"snapshots/{batch}-{uuid4().hex[:12]}"
    folder = root / snapshot
    path = str(folder / "fact")
    combined.repartition("order_month").write.partitionBy("order_month").parquet(path)
    saved = spark.read.parquet(path).cache()
    require(dict(saved.dtypes) == dict(combined.dtypes), "Fact schema changed")
    actual = controls(saved)
    expected = Decimal(prior["net"]) + Decimal(added["net"])
    require(actual["lines"] == prior["lines"] + added["lines"] and Decimal(actual["net"]) == expected,
            "Parquet reconciliation failed")
    sample_cols = [KEY, "order_date", "order_month", "net_sales", "payment_outcome"]
    sample = joined.select(*sample_cols).orderBy(KEY).limit(3).collect()
    require(saved.where(F.col(KEY).isin([r[KEY] for r in sample])).select(*sample_cols)
            .orderBy(KEY).collect() == sample, "Sample mismatch")
    LOG.info("PASS schema (%d columns), keys, count, sales and sample %s", len(saved.columns), sample)
    LOG.info("Parquet months %s", saved.groupBy("order_month").count().orderBy("order_month").collect())
    reports = write_reports(spark, folder, saved, clean, expected)
    history[batch] = dict(sha256=signature, accepted=incoming, replay=replay, joined=added, output=actual)
    checkpoint = dict(snapshot=snapshot, controls=actual, schema=dict(saved.dtypes),
                      batches=history, report_rows=reports)
    tmp = folder / "pending.json"
    tmp.write_text(json.dumps(checkpoint, indent=2, default=str) + "\n")
    tmp.replace(root / "current.json")
    LOG.info("COMMIT %s | %s | %.2f s", batch, actual, time.perf_counter() - start)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batches", nargs="+", choices=["batch1", "batch2"])
    parser.add_argument("--inputs", type=Path, default=Path("outputs"))
    parser.add_argument("--output", type=Path, default=Path("local_outputs/curated"))
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--partitions", type=int, default=8)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = session(args.master, args.partitions)
    try:
        LOG.info("Spark %s | %s | shuffle partitions %d", spark.version, args.master, args.partitions)
        for batch in args.batches:
            process(spark, args.inputs, args.output, batch)
            spark.catalog.clearCache()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
