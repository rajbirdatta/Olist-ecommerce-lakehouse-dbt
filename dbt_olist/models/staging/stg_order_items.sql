SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    shipping_limit_date,
    CAST(price AS DECIMAL(10, 2)) AS item_price,
    CAST(freight_value AS DECIMAL(10, 2)) AS freight_value,
    CAST(price + freight_value AS DECIMAL(10, 2)) AS total_item_value
FROM delta_scan('s3://olist-lakehouse/silver/order_items')

