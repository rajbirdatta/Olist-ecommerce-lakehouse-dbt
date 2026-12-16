import os
import sys
from pathlib import Path
from pyspark.sql import functions as F

sys.path.append("/workspace/src")
from spark_session import get_spark_session

RAW_DATA_DIR = Path("/workspace/data/raw")
BUCKET = os.getenv("MINIO_BUCKET", "olist-lakehouse")
BRONZE_BASE_PATH = f"s3a://{BUCKET}/bronze"

# Mapping of raw Olist CSV filenames -> clean Bronze Delta table names
TABLES = {
    "olist_customers_dataset.csv": "customers",
    "olist_geolocation_dataset.csv": "geolocation",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_orders_dataset.csv": "orders",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "product_category_name_translation.csv": "product_category_translation",
}


def ingest_all_bronze():
    spark = get_spark_session("Olist-Bronze-Ingestion")
    print(f"Starting Bronze ingestion from {RAW_DATA_DIR} -> {BRONZE_BASE_PATH}\n")

    missing_files = [f for f in TABLES if not (RAW_DATA_DIR / f).exists()]
    if missing_files:
        print("ERROR: Missing raw CSV files in data/raw/:")
        for f in missing_files:
            print(f"  - {f}")
        spark.stop()
        sys.exit(1)

    for csv_filename, table_name in TABLES.items():
        source_path = str(RAW_DATA_DIR / csv_filename)
        target_path = f"{BRONZE_BASE_PATH}/{table_name}"

        df = (
            spark.read.option("header", "true")
            .option("inferSchema", "false")  # Keep raw strings in Bronze; cast in Silver
            .option("multiLine", "true")     # Handles multiline review comments safely
            .option("escape", '"')
            .csv(source_path)
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(csv_filename))
        )

        row_count = df.count()
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(target_path)
        )
        print(f"[BRONZE] {table_name:<30} | {row_count:>8,} rows -> {target_path}")

    print("\nBronze ingestion completed successfully.")
    spark.stop()


if __name__ == "__main__":
    ingest_all_bronze()