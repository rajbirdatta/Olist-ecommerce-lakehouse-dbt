import os
import duckdb
import psycopg2
import pytest

DUCKDB_PATH = "/workspace/duckdb_store/olist_gold.duckdb"
MINIO_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_PASS = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

PG_USER = os.getenv("POSTGRES_USER", "olist_user")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "olist_pass")
PG_DB = os.getenv("POSTGRES_DB", "olist_dw")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")


@pytest.fixture(scope="module")
def duck_con():
    con = duckdb.connect(":memory:")
    con.execute("LOAD httpfs; LOAD delta;")
    con.execute(
        f"""
        CREATE SECRET minio_secret (
            TYPE S3,
            PROVIDER CONFIG,
            KEY_ID '{MINIO_USER}',
            SECRET '{MINIO_PASS}',
            ENDPOINT 'minio:9000',
            URL_STYLE 'path',
            USE_SSL false
        );
        """
    )
    yield con
    con.close()


def test_silver_orders_integrity(duck_con):
    res = duck_con.execute(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT order_id) AS unique_orders,
            SUM(CASE WHEN order_id IS NULL OR customer_id IS NULL THEN 1 ELSE 0 END) AS null_keys
        FROM delta_scan('s3://olist-lakehouse/silver/orders')
        """
    ).fetchone()
    assert res[0] == 99441, f"Expected 99,441 orders, got {res[0]}"
    assert res[0] == res[1], "Duplicate order_id found in Silver orders"
    assert res[2] == 0, "Null primary/foreign keys found in Silver orders"


def test_silver_order_items_non_negative_prices(duck_con):
    bad_rows = duck_con.execute(
        """
        SELECT COUNT(*)
        FROM delta_scan('s3://olist-lakehouse/silver/order_items')
        WHERE price < 0 OR freight_value < 0
        """
    ).fetchone()[0]
    assert bad_rows == 0, f"Found {bad_rows} order items with negative price or freight"


def test_silver_reviews_score_range(duck_con):
    out_of_range = duck_con.execute(
        """
        SELECT COUNT(*)
        FROM delta_scan('s3://olist-lakehouse/silver/order_reviews')
        WHERE review_score < 1 OR review_score > 5 OR review_score IS NULL
        """
    ).fetchone()[0]
    assert out_of_range == 0, f"Found {out_of_range} reviews outside 1-5 score range"


def test_silver_geolocation_deduplicated(duck_con):
    res = duck_con.execute(
        """
        SELECT COUNT(*), COUNT(DISTINCT zip_code_prefix)
        FROM delta_scan('s3://olist-lakehouse/silver/geolocation')
        """
    ).fetchone()
    assert res[0] == res[1] == 19015, "Geolocation should have 19,015 unique zip centroids"


def test_postgres_gold_tables_populated():
    conn = psycopg2.connect(
        dbname=PG_DB, user=PG_USER, password=PG_PASS, host="postgres", port=PG_PORT
    )
    expected_tables = [
        "dim_customers",
        "dim_products",
        "dim_sellers",
        "fct_orders",
        "mart_seller_performance",
        "mart_monthly_cohort_retention",
    ]
    with conn.cursor() as cur:
        for table in expected_tables:
            cur.execute(f"SELECT COUNT(*) FROM gold.{table};")
            count = cur.fetchone()[0]
            assert count > 0, f"PostgreSQL table gold.{table} is empty"
    conn.close()