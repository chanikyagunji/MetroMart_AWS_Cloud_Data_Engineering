-- Extension A: rolling five-minute order count over streamed orders (event time).
SELECT order_timestamp,
       COUNT(*) OVER (ORDER BY order_timestamp RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW) AS orders_last_5m
FROM orders WHERE order_id LIKE 'S%'
ORDER BY order_timestamp DESC
