-- Daily revenue and number of orders (completed orders only)
SELECT dt AS order_date,
       COUNT(DISTINCT order_id) AS orders,
       SUM(gross_amount) AS revenue_try
FROM orders
WHERE status = 'completed'
GROUP BY dt
ORDER BY dt
