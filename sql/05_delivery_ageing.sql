-- Delivery status ageing, including open orders with no delivery event (as of latest order).
WITH ref AS (SELECT MAX(order_timestamp) AS t FROM orders),
latest AS (
  SELECT order_id, delivery_status, event_timestamp,
         ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY event_timestamp DESC, event_id) AS rn
  FROM delivery_events
), x AS (
  SELECT COALESCE(l.delivery_status, 'no_delivery_event') AS status,
         date_diff('hour', COALESCE(l.event_timestamp, o.order_timestamp), a.t) AS age_hours
  FROM orders o CROSS JOIN ref a
  LEFT JOIN latest l ON l.order_id = o.order_id AND l.rn = 1
  WHERE o.order_status <> 'cancelled' AND o.channel <> 'store'
)
SELECT status, CASE WHEN age_hours < 24 THEN 'a: <1 day' WHEN age_hours < 72 THEN 'b: 1-3 days' ELSE 'c: 3+ days' END AS age_bucket,
       COUNT(*) AS orders
FROM x GROUP BY 1, 2 ORDER BY 1, 2
