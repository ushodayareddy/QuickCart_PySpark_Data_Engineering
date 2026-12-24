from pathlib import Path
from decimal import Decimal
from pyspark.sql import SparkSession, functions as F
from clean_loader import load_clean
from integration import build_fact

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("QuickCart Analytics Validation")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

clean = load_clean(spark, "outputs/batch1/clean")
orders, fact = build_fact(clean)
fact = fact.cache()

fact.createOrReplaceTempView("fact")

for name, df in clean.items():
    df.createOrReplaceTempView(name)


def check(label, condition):
    assert condition, label
    print("PASS:", label)


check("Order-line count preserved", fact.count() == 99790)

check(
    "Net sales preserved",
    fact.agg(F.sum("net_sales")).first()[0]
    == Decimal("404727387.80")
)

queries = {
    "duplicate_lines": """
        SELECT order_line_id, COUNT(*) AS n
        FROM fact
        GROUP BY order_line_id
        HAVING COUNT(*) > 1
    """,
    "unmatched_customers": """
        SELECT o.customer_id
        FROM orders o LEFT ANTI JOIN customers c
        ON o.customer_id = c.customer_id
    """,
    "unmatched_products": """
        SELECT o.product_id
        FROM orders o LEFT ANTI JOIN products p
        ON o.product_id = p.product_id
    """,
    "multiple_payments": """
        SELECT order_id
        FROM payments
        GROUP BY order_id
        HAVING COUNT(*) > 1
    """,
    "missing_payments": """
        SELECT DISTINCT o.order_id
        FROM orders o LEFT ANTI JOIN payments p
        ON o.order_id = p.order_id
    """,
    "missing_deliveries": """
        SELECT DISTINCT o.order_id
        FROM orders o LEFT ANTI JOIN deliveries d
        ON o.order_id = d.order_id
    """,
    "unmatched_payments": """
        SELECT DISTINCT p.order_id
        FROM payments p LEFT ANTI JOIN orders o
        ON p.order_id = o.order_id
    """,
    "unmatched_deliveries": """
        SELECT DISTINCT d.order_id
        FROM deliveries d LEFT ANTI JOIN orders o
        ON d.order_id = o.order_id
    """
}

expected = {
    "duplicate_lines": 0,
    "unmatched_customers": 0,
    "unmatched_products": 0,
    "multiple_payments": 5296,
    "missing_payments": 1593,
    "missing_deliveries": 2026,
    "unmatched_payments": 27,
    "unmatched_deliveries": 29
}

for name, sql in queries.items():
    result = spark.sql(sql).count()
    check(f"{name}: {result}", result == expected[name])

rank_queries = {
    "top_10_products": """
        SELECT category, product_id, total_spend, rank
        FROM (
            SELECT category, product_id,
                SUM(net_sales) AS total_spend,
                ROW_NUMBER() OVER (
                    PARTITION BY category
                    ORDER BY SUM(net_sales) DESC, product_id
                ) AS rank
            FROM fact
            GROUP BY category, product_id
        )
        WHERE rank <= 10
    """,
    "top_10_customers": """
        SELECT customer_city, customer_id, total_spend, rank
        FROM (
            SELECT customer_city, customer_id,
                SUM(net_sales) AS total_spend,
                ROW_NUMBER() OVER (
                    PARTITION BY customer_city
                    ORDER BY SUM(net_sales) DESC, customer_id
                ) AS rank
            FROM fact
            GROUP BY customer_city, customer_id
        )
        WHERE rank <= 10
    """
}

for name, sql in rank_queries.items():
    expected_df = spark.sql(sql)

    actual_df = spark.read.option("header", True).csv(
        f"outputs/analytics/batch1/{name}.csv"
    )

    actual_df = actual_df.select(*[
        F.col(field.name).cast(field.dataType).alias(field.name)
        for field in expected_df.schema
    ])

    check(
        f"{name} matches independent SQL",
        expected_df.exceptAll(actual_df).count() == 0
        and actual_df.exceptAll(expected_df).count() == 0
    )

all_queries = {**queries, **rank_queries}

Path("analytics_checks.sql").write_text(
    "\n\n".join(
        f"-- {name}\n{sql.strip()};"
        for name, sql in all_queries.items()
    )
)

print("\nALL 12 ANALYTICS VALIDATION CHECKS PASSED")

spark.stop()
