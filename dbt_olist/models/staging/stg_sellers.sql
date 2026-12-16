SELECT
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state
FROM delta_scan('s3://olist-lakehouse/silver/sellers')