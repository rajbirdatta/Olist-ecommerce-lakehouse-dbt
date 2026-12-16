WITH customer_orders AS (
    SELECT
        customer_unique_id,
        COUNT(DISTINCT order_id) AS lifetime_orders,
        SUM(gross_merchandise_value) AS lifetime_gmv,
        SUM(total_paid_value) AS lifetime_spend,
        MIN(order_purchase_timestamp) AS first_order_at,
        MAX(order_purchase_timestamp) AS last_order_at,
        AVG(avg_review_score) AS avg_customer_review_score
    FROM {{ ref('int_order_enriched') }}
    WHERE order_status NOT IN ('canceled', 'unavailable')
    GROUP BY customer_unique_id
),
latest_profile AS (
    SELECT
        c.customer_unique_id,
        c.customer_city,
        c.customer_state,
        c.customer_zip_code_prefix,
        g.latitude,
        g.longitude,
        ROW_NUMBER() OVER (PARTITION BY c.customer_unique_id ORDER BY o.order_purchase_timestamp DESC) AS rn
    FROM {{ ref('stg_customers') }} c
    JOIN {{ ref('stg_orders') }} o ON c.customer_id = o.customer_id
    LEFT JOIN {{ ref('stg_geolocation') }} g ON c.customer_zip_code_prefix = g.zip_code_prefix
)
SELECT
    lp.customer_unique_id,
    lp.customer_city,
    lp.customer_state,
    lp.customer_zip_code_prefix,
    lp.latitude,
    lp.longitude,
    COALESCE(co.lifetime_orders, 0) AS lifetime_orders,
    COALESCE(co.lifetime_gmv, 0) AS lifetime_gmv,
    COALESCE(co.lifetime_spend, 0) AS lifetime_spend,
    co.first_order_at,
    co.last_order_at,
    ROUND(co.avg_customer_review_score, 2) AS avg_customer_review_score,
    CASE WHEN COALESCE(co.lifetime_orders, 0) > 1 THEN TRUE ELSE FALSE END AS is_repeat_customer
FROM latest_profile lp
LEFT JOIN customer_orders co ON lp.customer_unique_id = co.customer_unique_id
WHERE lp.rn = 1