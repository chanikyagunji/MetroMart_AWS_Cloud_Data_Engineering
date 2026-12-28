-- Daily net sales by channel and city (cancelled orders excluded).
SELECT CAST(o.order_timestamp AS date) AS order_date, o.channel, c.city,
       COUNT(*) AS orders, SUM(o.net_amount) AS net_sales
FROM orders o LEFT JOIN customers c ON c.customer_id = o.customer_id
WHERE o.order_status <> 'cancelled'
GROUP BY 1, 2, 3
ORDER BY 1 DESC, 2, 3
