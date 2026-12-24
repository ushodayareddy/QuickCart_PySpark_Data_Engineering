import argparse
import shutil
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from clean_loader import load_clean
from integration import build_fact


def build_reports(fact, clean):

    # Mission 4: Business aggregations.
    daily = fact.groupBy("order_date").agg(
        F.sum("net_sales").alias("net_sales")
    )

    monthly = fact.groupBy("order_month").agg(
        F.sum("net_sales").alias("net_sales")
    )

    category = fact.groupBy("category").agg(
        F.sum("net_sales").alias("net_sales")
    )

    channel = fact.groupBy("channel").agg(
        F.sum("net_sales").alias("net_sales")
    )

    customers = fact.groupBy(
        "customer_id",
        "customer_name",
        "customer_city"
    ).agg(
        F.countDistinct("order_id").alias("order_count"),
        F.sum("net_sales").alias("total_spend"),
        F.max("order_date").alias("latest_order_date")
    ).withColumn(
        "repeat_customer",
        F.col("order_count") > 1
    )

    # Mission 5: Product category rankings.
    product_sales = fact.groupBy(
        "category", "product_id", "product_name"
    ).agg(
        F.sum("net_sales").alias("total_spend")
    )

    product_window = Window.partitionBy("category").orderBy(
        F.desc("total_spend"), F.asc("product_id")
    )

    top_products = product_sales.withColumn(
        "rank", F.row_number().over(product_window)
    ).filter("rank <= 10")

    # Customer rankings within each city.
    customer_window = Window.partitionBy("customer_city").orderBy(
        F.desc("total_spend"), F.asc("customer_id")
    )

    top_customers = customers.withColumn(
        "rank", F.row_number().over(customer_window)
    ).filter("rank <= 10")

    # Running daily revenue.
    revenue_window = Window.orderBy("order_date").rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )

    running_revenue = daily.withColumn(
        "running_revenue",
        F.sum("net_sales").over(revenue_window)
    )

    # Latest unique order per customer.
    order_grain = fact.select(
        "customer_id", "order_id", "order_date"
    ).distinct()

    latest_window = Window.partitionBy("customer_id").orderBy(
        F.desc("order_date"), F.desc("order_id")
    )

    latest_orders = order_grain.withColumn(
        "rank", F.row_number().over(latest_window)
    ).filter("rank = 1")

    # Payment records: preserve payment-attempt grain.
    payment_status = clean["payments"].groupBy(
        "payment_status"
    ).agg(
        F.count("*").alias("payment_records"),
        F.sum("payment_amount").alias("attempt_amount")
    )

    # Delivery duration: calculated at delivery-record grain.
    delivered = clean["deliveries"].filter(
        (F.col("delivery_status") == "DELIVERED") &
        F.col("dispatch_date").isNotNull() &
        F.col("delivery_date").isNotNull()
    ).withColumn(
        "duration_days",
        F.datediff("delivery_date", "dispatch_date")
    )

    delivery_duration = delivered.groupBy(
        "courier_partner"
    ).agg(
        F.count("*").alias("completed_deliveries"),
        F.round(F.avg("duration_days"), 2).alias("avg_days"),
        F.min("duration_days").alias("min_days"),
        F.max("duration_days").alias("max_days")
    )

    delivery_status = clean["deliveries"].groupBy(
        "delivery_status"
    ).count()

    # Missing and unmatched order links.
    order_ids = fact.select("order_id").distinct()

    payment_ids = clean["payments"].select(
        "order_id"
    ).distinct()

    delivery_ids = clean["deliveries"].select(
        "order_id"
    ).distinct()

    missing_payments = order_ids.join(
        payment_ids, "order_id", "left_anti"
    )

    missing_deliveries = order_ids.join(
        delivery_ids, "order_id", "left_anti"
    )

    unmatched_payments = clean["payments"].join(
        order_ids, "order_id", "left_anti"
    )

    unmatched_deliveries = clean["deliveries"].join(
        order_ids, "order_id", "left_anti"
    )

    return {
        "daily_revenue": daily.orderBy("order_date"),
        "monthly_revenue": monthly.orderBy("order_month"),
        "category_revenue": category.orderBy(F.desc("net_sales")),
        "channel_revenue": channel,
        "customer_lifetime_spend": customers,
        "top_10_products": top_products.orderBy("category", "rank"),
        "top_10_customers": top_customers.orderBy("customer_city", "rank"),
        "running_daily_revenue": running_revenue.orderBy("order_date"),
        "latest_customer_orders": latest_orders,
        "payment_status_summary": payment_status,
        "delivery_status_summary": delivery_status,
        "delivery_duration": delivery_duration,
        "missing_payments": missing_payments,
        "missing_deliveries": missing_deliveries,
        "unmatched_payments": unmatched_payments,
        "unmatched_deliveries": unmatched_deliveries
    }


def save_csv(df, destination):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)

    temp = destination.parent / (destination.stem + "_temp")

    df.coalesce(1).write.mode("overwrite").option(
        "header", True
    ).csv(str(temp))

    parts = list(temp.glob("part-*.csv"))

    if len(parts) != 1:
        raise RuntimeError("Expected exactly one CSV part file")

    parts[0].replace(destination)
    shutil.rmtree(temp)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input", default="outputs/batch1/clean"
    )
    parser.add_argument(
        "--output", default="outputs/analytics/batch1"
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("QuickCart Analytics")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    clean = load_clean(spark, args.input)
    _, fact = build_fact(clean)
    fact = fact.cache()

    print("Integrated fact rows:", fact.count())

    reports = build_reports(fact, clean)

    expected_revenue = fact.agg(
        F.sum("net_sales")
    ).first()[0]

    # Validate independent aggregates against source fact.
    for name in [
        "daily_revenue",
        "monthly_revenue",
        "category_revenue",
        "channel_revenue"
    ]:
        total = reports[name].agg(
            F.sum("net_sales")
        ).first()[0]

        assert total == expected_revenue
        print(f"PASS: {name} revenue = {total}")

    print("\nMISSION 4 AND MISSION 5 OUTPUTS")

    for name, df in reports.items():
        print(f"\nREPORT: {name}")
        df.show(10, truncate=False)
        save_csv(df, Path(args.output) / f"{name}.csv")

    print("\nPASS: All 16 analytics reports exported")
    print("PASS: Revenue aggregations reconciled")

    spark.stop()


if __name__ == "__main__":
    main()
