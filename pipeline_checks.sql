-- Views are registered by validate_pipeline.py. Check every line, including the replay.
WITH source AS (
    SELECT DISTINCT order_line_id, order_id, customer_id, product_id, order_date,
           quantity * unit_price - discount AS net
    FROM accepted
), mismatches AS (
    SELECT coalesce(s.order_line_id, f.order_line_id) AS line
    FROM source s FULL JOIN fact f ON s.order_line_id = f.order_line_id
    WHERE s.order_line_id IS NULL OR f.order_line_id IS NULL
       OR NOT (s.net <=> f.net_sales)
       OR NOT (s.order_id <=> f.order_id)
       OR NOT (s.order_date <=> f.order_date)
       OR NOT (date_format(s.order_date, 'yyyy-MM') <=> f.order_month)
       OR NOT (s.customer_id <=> f.customer_id)
       OR NOT (s.product_id <=> f.product_id)
)
SELECT (SELECT count(*) FROM mismatches) AS line_mismatches,
       (SELECT count(*) - count(DISTINCT order_line_id) FROM fact) AS duplicate_lines,
       (SELECT count(*) FROM fact LEFT ANTI JOIN customers USING (customer_id)) AS missing_customers,
       (SELECT count(*) FROM fact LEFT ANTI JOIN products USING (product_id)) AS missing_products,
       (SELECT count(*) FROM source) AS source_keys,
       (SELECT sum(net) FROM source) AS source_net,
       (SELECT sum(net_sales) FROM fact) AS saved_net,
       (SELECT count(*) FROM fact) AS saved_rows
