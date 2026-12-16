SELECT
    s.seller_id,
    s.seller_city,
    s.seller_state,
    COUNT(DISTINCT oi.order_id) AS total_orders,
    COUNT(*) AS total_units_sold,
    SUM(oi.item_price) AS total_gmv,
    SUM(oi.freight_value) AS total_freight,
    ROUND(AVG(oi.item_price), 2) AS avg_item_price,
    ROUND(AVG(o.avg_review_score), 2) AS avg_seller_review_score,
    ROUND(100.0 * AVG(CASE WHEN o.is_delivered_on_time THEN 1.0 ELSE 0.0 END), 2) AS on_time_delivery_pct
FROM {{ ref('stg_order_items') }} oi
JOIN {{ ref('dim_sellers') }} s ON oi.seller_id = s.seller_id
JOIN {{ ref('int_order_enriched') }} o ON oi.order_id = o.order_id
WHERE o.order_status NOT IN ('canceled', 'unavailable')
GROUP BY s.seller_id, s.seller_city, s.seller_state