SELECT
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    EXTRACT(EPOCH FROM (order_delivered_customer_date - order_purchase_timestamp)) / 86400.0 AS actual_delivery_days,
    EXTRACT(EPOCH FROM (order_estimated_delivery_date - order_delivered_customer_date)) / 86400.0 AS delivery_vs_estimate_days
FROM delta_scan('s3://olist-lakehouse/silver/orders')



