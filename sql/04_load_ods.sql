INSERT INTO ods.orders (order_id, order_date, user_id, amount, status)
SELECT order_id::UUID,
       TO_TIMESTAMP(order_date_text, 'FXDD.MM.YYYY HH24:MI:SS')::TIMESTAMP,
       customer_id::INTEGER,
       REPLACE(amount_text, ',', '.')::NUMERIC(10, 2),
       LOWER(BTRIM(status_text))
FROM stg.orders
WHERE batch_id = %(batch_id)s
ON CONFLICT (order_id) DO NOTHING;
