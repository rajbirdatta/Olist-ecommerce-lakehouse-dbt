import os
import sys
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DoubleType, IntegerType

sys.path.append("/workspace/src")
from spark_session import get_spark_session

BUCKET = os.getenv("MINIO_BUCKET", "olist-lakehouse")
BRONZE_BASE = f"s3a://{BUCKET}/bronze"
SILVER_BASE = f"s3a://{BUCKET}/silver"


def write_silver(df, table_name: str):
    target_path = f"{SILVER_BASE}/{table_name}"
    df_with_meta = df.withColumn("_silver_processed_at", F.current_timestamp())
    count = df_with_meta.count()
    (
        df_with_meta.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )
    print(f"[SILVER] {table_name:<25} | {count:>8,} rows -> {target_path}")


def transform_orders(spark):
    df = spark.read.format("delta").load(f"{BRONZE_BASE}/orders")
    clean = (
        df.filter(F.col("order_id").isNotNull())
        .dropDuplicates(["order_id"])
        .select(
            F.trim(F.col("order_id")).alias("order_id"),
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.lower(F.trim(F.col("order_status"))).alias("order_status"),
            F.to_timestamp("order_purchase_timestamp").alias("order_purchase_timestamp"),
            F.to_timestamp("order_approved_at").alias("order_approved_at"),
            F.to_timestamp("order_delivered_carrier_date").alias(
                "order_delivered_carrier_date"
            ),
            F.to_timestamp("order_delivered_customer_date").alias(
                "order_delivered_customer_date"
            ),
            F.to_timestamp("order_estimated_delivery_date").alias(
                "order_estimated_delivery_date"
            ),
        )
    )
    write_silver(clean, "orders")


def transform_order_items(spark):
    df = spark.read.format("delta").load(f"{BRONZE_BASE}/order_items")
    clean = (
        df.filter(F.col("order_id").isNotNull() & F.col("order_item_id").isNotNull())
        .dropDuplicates(["order_id", "order_item_id"])
        .select(
            F.trim(F.col("order_id")).alias("order_id"),
            F.col("order_item_id").cast(IntegerType()).alias("order_item_id"),
            F.trim(F.col("product_id")).alias("product_id"),
            F.trim(F.col("seller_id")).alias("seller_id"),
            F.to_timestamp("shipping_limit_date").alias("shipping_limit_date"),
            F.col("price").cast(DecimalType(10, 2)).alias("price"),
            F.col("freight_value").cast(DecimalType(10, 2)).alias("freight_value"),
        )
    )
    write_silver(clean, "order_items")


def transform_customers(spark):
    df = spark.read.format("delta").load(f"{BRONZE_BASE}/customers")
    clean = (
        df.filter(F.col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
        .select(
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.trim(F.col("customer_unique_id")).alias("customer_unique_id"),
            F.lpad(F.trim(F.col("customer_zip_code_prefix")), 5, "0").alias(
                "customer_zip_code_prefix"
            ),
            F.initcap(F.trim(F.col("customer_city"))).alias("customer_city"),
            F.upper(F.trim(F.col("customer_state"))).alias("customer_state"),
        )
    )
    write_silver(clean, "customers")


def transform_products(spark):
    products = spark.read.format("delta").load(f"{BRONZE_BASE}/products")
    translations = spark.read.format("delta").load(
        f"{BRONZE_BASE}/product_category_translation"
    )

    clean = (
        products.filter(F.col("product_id").isNotNull())
        .dropDuplicates(["product_id"])
        .join(translations, on="product_category_name", how="left")
        .select(
            F.trim(F.col("product_id")).alias("product_id"),
            F.coalesce(
                F.trim(F.col("product_category_name_english")),
                F.trim(F.col("product_category_name")),
                F.lit("uncategorized"),
            ).alias("product_category_english"),
            F.coalesce(F.trim(F.col("product_category_name")), F.lit("sem_categoria")).alias(
                "product_category_portuguese"
            ),
            F.col("product_name_lenght").cast(IntegerType()).alias("product_name_length"),
            F.col("product_description_lenght")
            .cast(IntegerType())
            .alias("product_description_length"),
            F.col("product_photos_qty").cast(IntegerType()).alias("product_photos_qty"),
            F.col("product_weight_g").cast(IntegerType()).alias("product_weight_g"),
            F.col("product_length_cm").cast(IntegerType()).alias("product_length_cm"),
            F.col("product_height_cm").cast(IntegerType()).alias("product_height_cm"),
            F.col("product_width_cm").cast(IntegerType()).alias("product_width_cm"),
        )
    )
    write_silver(clean, "products")


def transform_sellers(spark):
    df = spark.read.format("delta").load(f"{BRONZE_BASE}/sellers")
    clean = (
        df.filter(F.col("seller_id").isNotNull())
        .dropDuplicates(["seller_id"])
        .select(
            F.trim(F.col("seller_id")).alias("seller_id"),
            F.lpad(F.trim(F.col("seller_zip_code_prefix")), 5, "0").alias(
                "seller_zip_code_prefix"
            ),
            F.initcap(F.trim(F.col("seller_city"))).alias("seller_city"),
            F.upper(F.trim(F.col("seller_state"))).alias("seller_state"),
        )
    )
    write_silver(clean, "sellers")


def transform_payments(spark):
    df = spark.read.format("delta").load(f"{BRONZE_BASE}/order_payments")
    clean = (
        df.filter(F.col("order_id").isNotNull() & F.col("payment_sequential").isNotNull())
        .dropDuplicates(["order_id", "payment_sequential"])
        .select(
            F.trim(F.col("order_id")).alias("order_id"),
            F.col("payment_sequential").cast(IntegerType()).alias("payment_sequential"),
            F.lower(F.trim(F.col("payment_type"))).alias("payment_type"),
            F.col("payment_installments").cast(IntegerType()).alias("payment_installments"),
            F.col("payment_value").cast(DecimalType(10, 2)).alias("payment_value"),
        )
    )
    write_silver(clean, "order_payments")


def transform_reviews(spark):
    df = spark.read.format("delta").load(f"{BRONZE_BASE}/order_reviews")
    # Deduplicate by review_id keeping latest review_answer_timestamp
    w = Window.partitionBy("review_id").orderBy(
        F.to_timestamp("review_answer_timestamp").desc_nulls_last()
    )
    clean = (
        df.filter(F.col("review_id").isNotNull() & F.col("order_id").isNotNull())
        .withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .select(
            F.trim(F.col("review_id")).alias("review_id"),
            F.trim(F.col("order_id")).alias("order_id"),
            F.col("review_score").cast(IntegerType()).alias("review_score"),
            F.trim(F.col("review_comment_title")).alias("review_comment_title"),
            F.trim(F.col("review_comment_message")).alias("review_comment_message"),
            F.to_timestamp("review_creation_date").alias("review_creation_date"),
            F.to_timestamp("review_answer_timestamp").alias("review_answer_timestamp"),
        )
    )
    write_silver(clean, "order_reviews")


def transform_geolocation(spark):
    df = spark.read.format("delta").load(f"{BRONZE_BASE}/geolocation")
    # Deduplicate ~1M geolocation rows to 1 clean coordinate centroid per 5-digit zip prefix
    clean = (
        df.filter(F.col("geolocation_zip_code_prefix").isNotNull())
        .withColumn(
            "zip_code_prefix",
            F.lpad(F.trim(F.col("geolocation_zip_code_prefix")), 5, "0"),
        )
        .groupBy("zip_code_prefix")
        .agg(
            F.avg(F.col("geolocation_lat").cast(DoubleType())).alias("latitude"),
            F.avg(F.col("geolocation_lng").cast(DoubleType())).alias("longitude"),
            F.first(F.initcap(F.trim(F.col("geolocation_city"))), ignorenulls=True).alias(
                "city"
            ),
            F.first(F.upper(F.trim(F.col("geolocation_state"))), ignorenulls=True).alias(
                "state"
            ),
        )
    )
    write_silver(clean, "geolocation")


def run_all_silver():
    spark = get_spark_session("Olist-Silver-Transformations")
    print(f"Starting Silver transformations: {BRONZE_BASE} -> {SILVER_BASE}\n")

    transform_orders(spark)
    transform_order_items(spark)
    transform_customers(spark)
    transform_products(spark)
    transform_sellers(spark)
    transform_payments(spark)
    transform_reviews(spark)
    transform_geolocation(spark)

    print("\nSilver transformations completed successfully.")
    spark.stop()


if __name__ == "__main__":
    run_all_silver()