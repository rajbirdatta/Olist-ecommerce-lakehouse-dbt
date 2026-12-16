WITH customer_cohorts AS (
    SELECT
        customer_unique_id,
        DATE_TRUNC('month', MIN(order_purchase_timestamp))::DATE AS cohort_month
    FROM {{ ref('int_order_enriched') }}
    WHERE order_status NOT IN ('canceled', 'unavailable')
    GROUP BY customer_unique_id
),
order_activities AS (
    SELECT DISTINCT
        o.customer_unique_id,
        c.cohort_month,
        o.order_month AS activity_month,
        DATEDIFF('month', c.cohort_month, o.order_month) AS month_number
    FROM {{ ref('int_order_enriched') }} o
    JOIN customer_cohorts c ON o.customer_unique_id = c.customer_unique_id
    WHERE o.order_status NOT IN ('canceled', 'unavailable')
),
cohort_sizes AS (
    SELECT
        cohort_month,
        COUNT(DISTINCT customer_unique_id) AS cohort_size
    FROM customer_cohorts
    GROUP BY cohort_month
)
SELECT
    oa.cohort_month,
    cs.cohort_size,
    oa.month_number,
    COUNT(DISTINCT oa.customer_unique_id) AS active_customers,
    ROUND(100.0 * COUNT(DISTINCT oa.customer_unique_id) / cs.cohort_size, 2) AS retention_rate_pct
FROM order_activities oa
JOIN cohort_sizes cs ON oa.cohort_month = cs.cohort_month
GROUP BY oa.cohort_month, cs.cohort_size, oa.month_number
ORDER BY oa.cohort_month, oa.month_number