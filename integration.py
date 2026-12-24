from pyspark.sql import SparkSession, functions as F
from clean_loader import load_clean


def build_fact(clean):
    orders = (
        clean["orders"]
        .withColumn(
            "gross_amount",
            F.col("quantity") * F.col("unit_price")
        )
        .withColumn("discount_amount", F.col("discount"))
        .withColumn(
            "net_sales",
            F.col("gross_amount") - F.col("discount")
        )
    )

    customers = clean["customers"].select(
        "customer_id",
        "customer_name",
        "customer_segment",
        F.col("city").alias("customer_city")
    )

    products = clean["products"].select(
        "product_id", "product_name", "category", "brand"
    )

    # Aggregate payment attempts to order grain.
    payments = clean["payments"].groupBy("order_id").agg(
        F.count("*").alias("payment_count"),
        F.sum(
            F.when(
                F.col("payment_status") == "SUCCESS",
                F.col("payment_amount")
            ).otherwise(0)
        ).alias("successful_payment_amount"),
        F.max(
            F.when(
                F.col("payment_status") == "SUCCESS", 1
            ).otherwise(0)
        ).alias("has_successful_payment"),
        F.max(
            F.when(
                F.col("payment_status") == "PENDING", 1
            ).otherwise(0)
        ).alias("has_pending_payment")
    )

    # Aggregate delivery records to order grain.
    deliveries = clean["deliveries"].groupBy("order_id").agg(
        F.count("*").alias("delivery_count"),
        F.max(
            F.when(
                F.col("delivery_status") == "DELIVERED", 1
            ).otherwise(0)
        ).alias("has_delivered_record"),
        F.max(
            F.when(
                F.col("delivery_status") == "IN_TRANSIT", 1
            ).otherwise(0)
        ).alias("has_transit_record"),
        F.avg(
            F.when(
                F.col("delivery_status") == "DELIVERED",
                F.datediff("delivery_date", "dispatch_date")
            )
        ).alias("avg_delivery_duration")
    )

    fact = (
        orders
        .join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .join(payments, "order_id", "left")
        .join(deliveries, "order_id", "left")
        .fillna({"payment_count": 0, "delivery_count": 0})
        .withColumn(
            "payment_outcome",
            F.when(F.col("payment_count") == 0, "MISSING")
            .when(F.col("has_successful_payment") == 1, "SUCCESS")
            .when(F.col("has_pending_payment") == 1, "PENDING")
            .otherwise("FAILED")
        )
        .withColumn(
            "delivery_outcome",
            F.when(F.col("delivery_count") == 0, "MISSING")
            .when(F.col("has_delivered_record") == 1, "HAS_DELIVERED_RECORD")
            .when(F.col("has_transit_record") == 1, "IN_TRANSIT")
            .otherwise("PENDING")
        )
        .withColumn(
            "order_month",
            F.date_format("order_date", "yyyy-MM")
        )
    )

    return orders, fact


def totals(df):
    return df.agg(
        F.count("*").alias("rows"),
        F.sum("net_sales").alias("revenue")
    ).first()


def main():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("QuickCart Integration")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    clean = load_clean(spark, "outputs/batch1/clean")

    print("\nSOURCE COUNTS")

    for name, df in clean.items():
        print(name, df.count())

    orders, fact = build_fact(clean)

    orders = orders.cache()
    fact = fact.cache()

    # T03 and T07: intentionally incorrect join.
    naive = (
        orders
        .join(
            clean["payments"].select("order_id", "payment_id"),
            "order_id", "left"
        )
        .join(
            clean["deliveries"].select("order_id", "delivery_id"),
            "order_id", "left"
        )
    )

    before = totals(orders)
    incorrect = totals(naive)
    corrected = totals(fact)

    print("\nT03 - ROW MULTIPLICATION")
    print("Original rows:", before.rows)
    print("Incorrect join rows:", incorrect.rows)
    print("Corrected join rows:", corrected.rows)

    print("\nT07 - REVENUE RECONCILIATION")
    print("Original revenue:", before.revenue)
    print("Incorrect join revenue:", incorrect.revenue)
    print("Corrected join revenue:", corrected.revenue)

    assert before.rows == corrected.rows
    assert before.revenue == corrected.revenue

    assert fact.select("order_line_id").distinct().count() == before.rows

    print("\nPASS: No row multiplication")
    print("PASS: Revenue preserved")
    print("PASS: Unique order-line keys")

    fact.select(
        "order_line_id",
        "order_id",
        "category",
        "net_sales",
        "payment_outcome",
        "delivery_outcome"
    ).show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
