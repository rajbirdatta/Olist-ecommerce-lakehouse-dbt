WITH item_agg AS (
    SELECT
        order_id,
        COUNT(*) AS total_items,
        COUNT(DISTINCT product_id) AS distinct_products,
        COUNT(DISTINCT seller_id) AS distinct_sellers,
        SUM(item_price) AS gross_merchandise_value,
        SUM(freight_value) AS total_freight_value,
        SUM(total_item_value) AS total_order_item_value
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
),
payment_agg AS (
    SELECT
        order_id,
        SUM(payment_value) AS total_paid_value,
        MAX(payment_installments) AS max_installments,
        STRING_AGG(DISTINCT payment_type, ', ' ORDER BY payment_type) AS payment_methods
    FROM {{ ref('stg_payments') }}
    GROUP BY order_id
),
review_agg AS (
    SELECT
        order_id,
        AVG(review_score) AS avg_review_score,
        COUNT(review_id) AS review_count
    FROM {{ ref('stg_reviews') }}
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.customer_id,
    c.customer_unique_id,
    c.customer_city,
    c.customer_state,
    o.order_status,
    o.order_purchase_timestamp,
    DATE_TRUNC('month', o.order_purchase_timestamp)::DATE AS order_month,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    ROUND(o.actual_delivery_days, 2) AS actual_delivery_days,
    ROUND(o.delivery_vs_estimate_days, 2) AS delivery_vs_estimate_days,
    CASE
        WHEN o.order_delivered_customer_date IS NULL THEN NULL
        WHEN o.order_delivered_customer_date <= o.order_estimated_delivery_date THEN TRUE
        ELSE FALSE
    END AS is_delivered_on_time,
    COALESCE(i.total_items, 0) AS total_items,
    COALESCE(i.distinct_products, 0) AS distinct_products,
    COALESCE(i.distinct_sellers, 0) AS distinct_sellers,
    COALESCE(i.gross_merchandise_value, 0) AS gross_merchandise_value,
    COALESCE(i.total_freight_value, 0) AS total_freight_value,
    COALESCE(i.total_order_item_value, 0) AS total_order_item_value,
    COALESCE(p.total_paid_value, 0) AS total_paid_value,
    COALESCE(p.max_installments, 1) AS max_installments,
    p.payment_methods,
    r.avg_review_score,
    COALESCE(r.review_count, 0) AS review_count
FROM {{ ref('stg_orders') }} o
LEFT JOIN {{ ref('stg_customers') }} c ON o.customer_id = c.customer_id
LEFT JOIN item_agg i ON o.order_id = i.order_id
LEFT JOIN payment_agg p ON o.order_id = p.order_id
LEFT JOIN review_agg r ON o.order_id = r.order_id