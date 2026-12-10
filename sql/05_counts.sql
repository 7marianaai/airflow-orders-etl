SELECT b.batch_id,
       COUNT(o.row_no) AS stg_rows,
       COUNT(DISTINCT NULLIF(BTRIM(o.order_id), '')::UUID) AS stg_unique,
       b.processed_at IS NOT NULL AS applied
FROM stg.batches AS b
LEFT JOIN stg.orders AS o USING (batch_id)
GROUP BY b.batch_id
ORDER BY b.batch_id;

SELECT COUNT(*) AS ods_rows,
       COUNT(DISTINCT order_id) AS ods_unique,
       MD5(STRING_AGG(
           ROW(order_id, order_date, user_id, amount, status)::TEXT,
           '|' ORDER BY order_id
       )) AS ods_checksum
FROM ods.orders;
