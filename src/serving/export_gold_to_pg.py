import os
import duckdb
import psycopg2
from sqlalchemy import create_engine

DUCKDB_PATH = "/workspace/duckdb_store/olist_gold.duckdb"

PG_USER = os.getenv("POSTGRES_USER", "olist_user")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "olist_pass")
PG_DB = os.getenv("POSTGRES_DB", "olist_dw")
PG_HOST = "postgres"
PG_PORT = os.getenv("POSTGRES_PORT", "5432")

GOLD_TABLES = [
    "dim_customers",
    "dim_products",
    "dim_sellers",
    "fct_orders",
    "mart_seller_performance",
    "mart_monthly_cohort_retention",
]


def export_gold_layers():
    con = duckdb.connect(DUCKDB_PATH, read_only=True)

    # Ensure 'gold' schema exists in PostgreSQL
    pg_conn = psycopg2.connect(
        dbname=PG_DB, user=PG_USER, password=PG_PASS, host=PG_HOST, port=PG_PORT
    )
    pg_conn.autocommit = True
    with pg_conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS gold;")
    pg_conn.close()

    engine = create_engine(
        f"postgresql+psycopg2://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    )

    print("Syncing Gold marts from DuckDB -> PostgreSQL (schema: gold)...\n")
    for table in GOLD_TABLES:
        df = con.execute(f"SELECT * FROM main_gold.{table}").df()
        df.to_sql(
            name=table,
            con=engine,
            schema="gold",
            if_exists="replace",
            index=False,
            chunksize=5000,
        )
        print(f"[POSTGRES GOLD] gold.{table:<32} | {len(df):>8,} rows synced")

    con.close()
    print("\nGold layer export to PostgreSQL completed successfully.")


if __name__ == "__main__":
    export_gold_layers()