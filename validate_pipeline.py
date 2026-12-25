"""Read-only reconciliation for the two supplied batches and the published snapshot."""
import argparse
import csv
import json
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

from clean_loader import load_clean
from spark_pipeline import check_snapshot, latest, require, session


def records(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        yield from csv.DictReader(stream)


def reconcile(raw, inputs, state, destination):
    rows = []
    lines, masters = {}, {}
    attempts = {"payments": Counter(), "deliveries": Counter()}
    by_product, by_customer = defaultdict(Counter), defaultdict(Counter)
    sales = Decimal("0.00")
    for batch in ("batch1", "batch2"):
        directory = inputs / batch
        src = raw if batch == "batch1" else raw / batch
        for table in ("customers", "products", "payments", "deliveries", "orders"):
            filename = table + ".csv"
            source = sum(1 for _ in records(src / filename))
            rejected = sum(1 for _ in records(directory / "rejected" / filename))
            accepted = list(records(directory / "clean" / filename))
            require(source == len(accepted) + rejected, f"Count mismatch: {batch}/{table}")
            row = dict(batch=batch, dataset=table, source=source, accepted=len(accepted), rejected=rejected)
            if table in ("customers", "products"):
                key = "customer_id" if table == "customers" else "product_id"
                lookup = {r[key]: r for r in accepted}
                require(len(lookup) == len(accepted), f"Duplicate {key}")
                require(masters.setdefault(table, lookup) == lookup, "Master snapshot changed")
            elif table in attempts:
                attempts[table].update(r["order_id"] for r in accepted)
            else:
                before = len(lines)
                prior = sales
                seen = set()
                for r in accepted:
                    key = r["order_line_id"]
                    require(key and key not in seen, f"Invalid clean key {key}")
                    seen.add(key)
                    if key in lines:
                        require(r == lines[key], f"Conflicting replay {key}")
                        print("Verified exact replay", key, r["order_date"])
                        continue
                    lines[key] = r
                    net = int(r["quantity"]) * Decimal(r["unit_price"]) - Decimal(r["discount"])
                    sales += net
                    p, c = r["product_id"], r["customer_id"]
                    by_product[masters["products"][p]["category"]][p] += net
                    by_customer[masters["customers"][c]["city"]][c] += net
                checkpoint = state["batches"][batch]
                joined = checkpoint["joined"]
                saved = checkpoint["output"]
                require((len(lines) - before, sales - prior) == (joined["lines"], Decimal(joined["net"])),
                        "Independent join reconciliation failed")
                require((len(lines), sales) == (saved["lines"], Decimal(saved["net"])),
                        "Cumulative checkpoint mismatch")
                row.update(replays=len(accepted) - joined["lines"], joined_new=joined["lines"],
                           new_sales=joined["net"], cumulative_output=len(lines), cumulative_sales=sales)
                print("PASS", row)
            rows.append(row)
    require((len(lines), sales) == (103782, Decimal("421466158.05")), "Handoff controls failed")
    with destination.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[-1].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print("PASS source = accepted + rejected for all 10 inputs")
    return by_product, by_customer, attempts, {r["order_id"] for r in lines.values()}


def check_rankings(frame, groups, group, key):
    expected = {(name, rank, item, amount)
                for name, spend in groups.items()
                for rank, (item, amount) in enumerate(
                    sorted(spend.items(), key=lambda pair: (-pair[1], pair[0]))[:10], 1)}
    actual = frame.select(group, "rank", key, "total_spend").collect()
    require(len(actual) == len(expected) and set(actual) == expected, f"Ranking mismatch: {key}")
    print(f"PASS {len(actual)} {key} rankings including spend and tie-breaks")


def validate(spark, args):
    state = latest(args.output)
    args.evidence.mkdir(parents=True, exist_ok=True)
    products, customers, attempts, ids = reconcile(
        args.raw, args.inputs, state, args.evidence / "reconciliation.csv")
    spark.sparkContext.setJobDescription("M6 | Verify saved fact schema, keys and revenue")
    fact = check_snapshot(spark, args.output, state)
    fact.createOrReplaceTempView("fact")
    first, second = [load_clean(spark, args.inputs / name / "clean") for name in ("batch1", "batch2")]
    first["orders"].unionByName(second["orders"]).createOrReplaceTempView("accepted")
    for table in ("customers", "products"):
        first[table].createOrReplaceTempView(table)
    spark.sparkContext.setJobDescription("M8 | Reconcile every accepted order line with Parquet")
    query = Path(__file__).with_name("pipeline_checks.sql").read_text()
    result = spark.sql(query).first().asDict()
    failures = ("line_mismatches", "duplicate_lines", "missing_customers", "missing_products")
    require(all(result[k] == 0 for k in failures), f"SQL mismatch {result}")
    require(result["saved_net"] == result["source_net"] == Decimal("421466158.05")
            and result["saved_rows"] == result["source_keys"] == 103782, "SQL totals differ")
    print("PASS Spark SQL", result)
    spark.sparkContext.setJobDescription("M8 | Check 16 reports, rankings and unmatched order links")
    reports = {}
    for name, expected in state["report_rows"].items():
        frame = spark.read.parquet(str(args.output / state["snapshot"] / "reports" / name))
        require(frame.count() == expected, f"Report count: {name}")
        reports[name] = frame
    require(len(reports) == 16, "Expected all 16 reports")
    check_rankings(reports["top_10_products"], products, "category", "product_id")
    check_rankings(reports["top_10_customers"], customers, "customer_city", "customer_id")
    print("PASS", len(ids), "distinct orders")
    for table, counts in attempts.items():
        missing = ids - counts.keys()
        unmatched = counts.keys() - ids
        multiple = sum(counts[k] > 1 for k in ids)
        for prefix, expected in [("missing", missing), ("unmatched", unmatched)]:
            actual = reports[f"{prefix}_{table}"].select("order_id").collect()
            require({r.order_id for r in actual} == expected, f"{prefix} {table}")
        column = "payment_count" if table == "payments" else "delivery_count"
        saved_counts = fact.select("order_id", column).distinct().collect()
        require(len(saved_counts) == len(ids) and all(counts[k] == n for k, n in saved_counts),
                f"Attempt count mismatch for {table}")
        result[table] = dict(multiple=multiple, missing=len(missing), unmatched_ids=len(unmatched),
                             unmatched_records=sum(counts[k] for k in unmatched))
        print("PASS", table, result[table])
    print("PASS all 16 Parquet report row counts and both cumulative controls")
    (args.evidence / "validation.json").write_text(json.dumps(result, default=str, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=Path("input"))
    parser.add_argument("--inputs", type=Path, default=Path("outputs"))
    parser.add_argument("--output", type=Path, default=Path("local_outputs/curated"))
    parser.add_argument("--evidence", type=Path, default=Path("local_outputs/evidence"))
    args = parser.parse_args()
    spark = session("local[2]", 8)
    try:
        validate(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
