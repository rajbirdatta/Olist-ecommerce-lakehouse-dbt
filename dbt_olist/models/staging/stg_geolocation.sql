SELECT
    zip_code_prefix,
    latitude,
    longitude,
    city,
    state
FROM delta_scan('s3://olist-lakehouse/silver/geolocation')