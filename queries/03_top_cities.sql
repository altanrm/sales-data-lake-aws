-- Ten cities with the highest revenue, with the average order value
SELECT city,
       COUNT(DISTINCT order_id) AS orders,
       SUM(gross_amount) AS revenue_try,
       ROUND(SUM(gross_amount) / COUNT(DISTINCT order_id), 2) AS avg_order_value_try
FROM orders
WHERE status = 'completed'
GROUP BY city
ORDER BY revenue_try DESC
LIMIT 10
