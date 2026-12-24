-- Ingestion verification queries, not the downstream analytics implementation.
-- Register the five cleaned DataFrames with names customers, products, orders,
-- payments, deliveries using clean_loader.load_clean() and createOrReplaceTempView.
SELECT COUNT(*) AS accepted_order_lines, COUNT(DISTINCT order_id) AS distinct_orders,
       SUM(quantity * unit_price) AS gross_amount,
       SUM(discount) AS discounts,
       SUM(quantity * unit_price - discount) AS net_sales
FROM orders;

-- Expect zero rows. An order ID may contain multiple distinct line IDs.
SELECT order_line_id, COUNT(*) AS occurrences
FROM orders GROUP BY order_line_id HAVING COUNT(*) > 1;

-- Expect zero rows for accepted orders.
SELECT o.order_line_id, o.customer_id FROM orders o
LEFT ANTI JOIN customers c ON o.customer_id = c.customer_id;
SELECT o.order_line_id, o.product_id FROM orders o
LEFT ANTI JOIN products p ON o.product_id = p.product_id;

-- Multi-attempt payment orders are legitimate; aggregate them at ORDER grain
-- before joining to line-level facts. Do NOT sum line revenue after a raw multi-row join.
SELECT order_id, COUNT(*) AS payment_records
FROM payments GROUP BY order_id HAVING COUNT(*) > 1;

-- These exceptions are expected, not silent data loss.
SELECT DISTINCT o.order_id FROM orders o LEFT ANTI JOIN payments p ON o.order_id = p.order_id;
SELECT DISTINCT o.order_id FROM orders o LEFT ANTI JOIN deliveries d ON o.order_id = d.order_id;
SELECT DISTINCT p.order_id FROM payments p LEFT ANTI JOIN orders o ON p.order_id = o.order_id;
SELECT DISTINCT d.order_id FROM deliveries d LEFT ANTI JOIN orders o ON d.order_id = o.order_id;
