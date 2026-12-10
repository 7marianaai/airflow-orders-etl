SELECT row_no
FROM stg.orders
WHERE batch_id = %(batch_id)s
  AND (
       NULLIF(BTRIM(order_id), '') IS NULL
    OR NULLIF(BTRIM(order_date_text), '') IS NULL
    OR NULLIF(BTRIM(customer_id), '') IS NULL
    OR NULLIF(BTRIM(amount_text), '') IS NULL
    OR NULLIF(BTRIM(status_text), '') IS NULL
  );
