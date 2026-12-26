-- Share of order lines that were returned, per category
SELECT category,
       COUNT(*) AS order_lines,
       COUNT(CASE WHEN status = 'returned' THEN 1 END) AS returned,
       ROUND(100.0 * COUNT(CASE WHEN status = 'returned' THEN 1 END) / COUNT(*), 2) AS return_rate_pct
FROM orders
GROUP BY category
ORDER BY return_rate_pct DESC
