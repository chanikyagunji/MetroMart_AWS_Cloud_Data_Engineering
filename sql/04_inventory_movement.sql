-- Inventory movement by product and location.
SELECT product_id, location_id,
       SUM(CASE WHEN stock_change > 0 THEN stock_change ELSE 0 END) AS stock_in,
       SUM(CASE WHEN stock_change < 0 THEN -stock_change ELSE 0 END) AS stock_out,
       SUM(stock_change) AS net_change
FROM inventory_events
GROUP BY product_id, location_id
ORDER BY ABS(SUM(stock_change)) DESC, product_id, location_id
