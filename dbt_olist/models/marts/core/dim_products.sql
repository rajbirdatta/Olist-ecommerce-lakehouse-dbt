SELECT
    p.product_id,
    p.product_category_english,
    p.product_category_portuguese,
    p.product_weight_g,
    p.product_length_cm,
    p.product_height_cm,
    p.product_width_cm,
    ROUND((p.product_length_cm * p.product_height_cm * p.product_width_cm) / 1000.0, 2) AS volume_liters,
    p.product_photos_qty
FROM {{ ref('stg_products') }} p
