SELECT
    product_id,
    product_category_english,
    product_category_portuguese,
    product_name_length,
    product_description_length,
    product_photos_qty,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm
FROM delta_scan('s3://olist-lakehouse/silver/products')
