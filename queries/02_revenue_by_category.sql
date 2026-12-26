-- Revenue per category and its share of the total
SELECT category,
       SUM(gross_amount) AS revenue_try,
       ROUND(100.0 * SUM(gross_amount) / SUM(SUM(gross_amount)) OVER (), 1) AS share_pct
FROM orders
WHERE status = 'completed'
GROUP BY category
ORDER BY revenue_try DESC
