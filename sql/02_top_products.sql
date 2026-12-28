-- Top 10 products by net sales, with quantity.
SELECT product_id, SUM(net_amount) AS net_sales, SUM(quantity) AS units
FROM orders WHERE order_status <> 'cancelled'
GROUP BY product_id ORDER BY net_sales DESC, product_id LIMIT 10
