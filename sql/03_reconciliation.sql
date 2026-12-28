-- Payment/order reconciliation: unmatched payments, unpaid orders, amount mismatches.
WITH paid AS (
  SELECT order_id, SUM(payment_amount) AS paid_amount FROM payments
  WHERE payment_status = 'success' GROUP BY order_id
), j AS (
  SELECT o.order_id AS oid, p.order_id AS pid, o.net_amount, p.paid_amount, o.order_status
  FROM orders o FULL OUTER JOIN paid p ON o.order_id = p.order_id
)
SELECT CASE WHEN oid IS NULL THEN 'unmatched_payment'
            WHEN pid IS NULL THEN 'unpaid_order'
            WHEN ABS(net_amount - paid_amount) > 0.01 THEN 'amount_mismatch'
            ELSE 'matched' END AS result,
       COUNT(*) AS records, SUM(net_amount) AS order_value, SUM(paid_amount) AS paid_value
FROM j WHERE order_status IS NULL OR order_status <> 'cancelled'
GROUP BY 1 ORDER BY 1
