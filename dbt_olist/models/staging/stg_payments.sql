SELECT
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    CAST(payment_value AS DECIMAL(10, 2)) AS payment_value
FROM delta_scan('s3://olist-lakehouse/silver/order_payments')



