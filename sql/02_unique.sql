SELECT order_id::UUID, COUNT(*) AS n_records
FROM stg.orders
WHERE batch_id = %(batch_id)s AND NULLIF(BTRIM(order_id), '') IS NOT NULL
GROUP BY order_id::UUID
HAVING COUNT(*) > 1;
