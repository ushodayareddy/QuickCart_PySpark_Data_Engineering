-- duplicate_lines
SELECT order_line_id, COUNT(*) AS n
        FROM fact
        GROUP BY order_line_id
        HAVING COUNT(*) > 1;

-- unmatched_customers
SELECT o.customer_id
        FROM orders o LEFT ANTI JOIN customers c
        ON o.customer_id = c.customer_id;

-- unmatched_products
SELECT o.product_id
        FROM orders o LEFT ANTI JOIN products p
        ON o.product_id = p.product_id;

-- multiple_payments
SELECT order_id
        FROM payments
        GROUP BY order_id
        HAVING COUNT(*) > 1;

-- missing_payments
SELECT DISTINCT o.order_id
        FROM orders o LEFT ANTI JOIN payments p
        ON o.order_id = p.order_id;

-- missing_deliveries
SELECT DISTINCT o.order_id
        FROM orders o LEFT ANTI JOIN deliveries d
        ON o.order_id = d.order_id;

-- unmatched_payments
SELECT DISTINCT p.order_id
        FROM payments p LEFT ANTI JOIN orders o
        ON p.order_id = o.order_id;

-- unmatched_deliveries
SELECT DISTINCT d.order_id
        FROM deliveries d LEFT ANTI JOIN orders o
        ON d.order_id = o.order_id;

-- top_10_products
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
        WHERE rank <= 10;

-- top_10_customers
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
        WHERE rank <= 10;