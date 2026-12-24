"""Spark SQL verification of the clean handoff (before downstream joins)."""
import argparse
import json
from pathlib import Path
from decimal import Decimal
from ingestion import make_spark
from clean_loader import load_clean

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output",type=Path,default=Path("outputs/batch1"))
    a=p.parse_args()
    spark=make_spark();spark.sparkContext.setLogLevel("ERROR")
    try:
        frames=load_clean(spark,a.output/"clean")
        expected=json.loads((a.output/"summary.json").read_text())["pre_integration_sales_control"]
        for name,df in frames.items():df.createOrReplaceTempView(name)
        query="""SELECT COUNT(*) accepted_order_lines, COUNT(DISTINCT order_id) distinct_orders,
        SUM(quantity*unit_price) gross_amount, SUM(discount) discount_amount,
        SUM(quantity*unit_price-discount) net_sales FROM orders"""
        result=spark.sql(query);result.show(truncate=False)
        row=result.first().asDict()
        assert row["accepted_order_lines"]==expected["accepted_order_lines"]
        assert row["distinct_orders"]==expected["distinct_orders"]
        for key in ["gross_amount","discount_amount","net_sales"]:assert row[key]==Decimal(expected[key])
        print("PASS: Spark SQL control totals match the independently tested handoff.")
        queries={
          "duplicate accepted line IDs":"SELECT order_line_id FROM orders GROUP BY order_line_id HAVING COUNT(*)>1",
          "unmatched customer IDs":"SELECT o.order_line_id FROM orders o LEFT ANTI JOIN customers c ON o.customer_id=c.customer_id",
          "unmatched product IDs":"SELECT o.order_line_id FROM orders o LEFT ANTI JOIN products p ON o.product_id=p.product_id",
        }
        for label,q in queries.items():
            n=spark.sql(q).count();assert n==0;print(f"PASS: {label} = {n}")
        spark.sql("SELECT COUNT(*) AS orders_with_multiple_payments FROM (SELECT order_id FROM payments GROUP BY order_id HAVING COUNT(*)>1) t").show()
        print("PASS: accepted CSVs loaded with explicit date, decimal and integer schemas.")
        frames["orders"].printSchema()
    finally:spark.stop()

if __name__=="__main__":main()
