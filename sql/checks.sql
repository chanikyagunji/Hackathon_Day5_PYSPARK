-- name: row_counts
SELECT 'silver_order_lines' AS table_name, COUNT(*) AS rows FROM orders
UNION ALL SELECT 'fact_sales', COUNT(*) FROM fact_sales
UNION ALL SELECT 'rejected_order_lines', COUNT(*) FROM rejected_orders;

-- name: duplicate_order_line_keys_in_rejects
SELECT rejection_reason, COUNT(*) AS rows, COUNT(DISTINCT order_id, product_id) AS business_keys
FROM rejected_orders WHERE rejection_reason LIKE 'DUPLICATE%' GROUP BY rejection_reason;

-- name: duplicate_order_line_keys_in_accepted
SELECT order_id, product_id, COUNT(*) AS copies FROM orders
GROUP BY order_id, product_id HAVING COUNT(*) > 1;

-- name: unmatched_master_keys
SELECT 'customer_id' AS missing_key, COUNT(*) AS lines, COUNT(DISTINCT o.customer_id) AS distinct_ids
FROM orders o LEFT ANTI JOIN customers c ON o.customer_id = c.customer_id
UNION ALL
SELECT 'product_id', COUNT(*), COUNT(DISTINCT o.product_id)
FROM orders o LEFT ANTI JOIN products p ON o.product_id = p.product_id;

-- name: net_sales_before_after_integration
SELECT (SELECT SUM(CAST(quantity * unit_price - discount AS DECIMAL(18,2))) FROM orders) AS before_join,
       (SELECT SUM(net_sales) FROM fact_sales) AS after_join;

-- name: multiple_payment_orders
SELECT payment_records, successful_payments, payment_state, COUNT(*) AS orders
FROM order_summary WHERE payment_records > 1
GROUP BY payment_records, successful_payments, payment_state ORDER BY 1, 2, 3;

-- name: missing_payment_or_delivery
SELECT payment_state = 'NO_PAYMENT' AS missing_payment,
       delivery_status = 'NO_DELIVERY_RECORD' AS missing_delivery, COUNT(*) AS orders
FROM order_summary
WHERE payment_state = 'NO_PAYMENT' OR delivery_status = 'NO_DELIVERY_RECORD'
GROUP BY 1, 2 ORDER BY 1, 2;

-- name: top_product_ranking_mismatches
WITH independent AS (
  SELECT category, MAX(total) AS best FROM (
    SELECT category, product_id, SUM(net_sales) AS total FROM fact_sales
    WHERE product_matched GROUP BY category, product_id) GROUP BY category)
SELECT i.category, i.best, t.net_sales AS ranked_first
FROM independent i FULL OUTER JOIN (SELECT * FROM top_products_by_category WHERE rank = 1) t
  ON i.category = t.category
WHERE NOT (i.best <=> t.net_sales);

-- name: top_customer_ranking_mismatches
WITH independent AS (
  SELECT customer_city, MAX(total) AS best FROM (
    SELECT customer_city, customer_id, SUM(net_sales) AS total FROM fact_sales
    WHERE customer_matched GROUP BY customer_city, customer_id) GROUP BY customer_city)
SELECT i.customer_city, i.best, t.total_spend AS ranked_first
FROM independent i FULL OUTER JOIN (SELECT * FROM top_customers_by_city WHERE rank = 1) t
  ON i.customer_city = t.customer_city
WHERE NOT (i.best <=> t.total_spend);

-- name: orphan_payments
SELECT reason, COUNT(*) AS records FROM payment_exceptions GROUP BY reason;
