# Olist E-Commerce Medallion Lakehouse & dbt Analytics Platform

An end-to-end containerized data engineering platform implementing the **Medallion Architecture (Bronze → Silver → Gold)** on the Brazilian E-Commerce Public Dataset by Olist (~100,000 orders across 9 relational tables).

## Architecture

```text
Raw Kaggle CSVs (data/raw/)
        │
        ▼  [PySpark 3.5 + Delta Lake 3.3]
MinIO S3A: s3a://olist-lakehouse/bronze/   (Immutable raw Delta tables + ingestion metadata)
        │
        ▼  [PySpark 3.5 Cleansing, Typing & Deduplication]
MinIO S3A: s3a://olist-lakehouse/silver/   (Typed Delta tables, English categories, zip centroids)
        │
        ▼  [DuckDB delta_scan() + dbt-core 1.8]
DuckDB & PostgreSQL (schema: gold)         (Star schema dims/facts + seller & cohort marts)
```

## Tech Stack

* **Object Storage:** MinIO (S3-compatible storage hosting Bronze & Silver Delta Lake tables)
* **Distributed Compute & Storage Format:** Apache Spark 3.5.3 + Delta Lake 3.3.0
* **Analytical Transformation & Data Testing:** dbt-core 1.8 + DuckDB (`delta` & `httpfs` extensions)
* **BI Serving Warehouse:** PostgreSQL 16 (`gold` schema)
* **Quality Assurance:** dbt schema tests (24 checks) + Pytest automated Lakehouse validation suite
* **Infrastructure:** Docker Compose (memory-tuned to run comfortably within 12 GB host RAM)

## Repository Structure

```text
olist-ecommerce-lakehouse-dbt/
├── compose.yaml                    # Multi-container stack (MinIO, Spark, Postgres, Runner)
├── Makefile                        # Shortcut commands for pipeline execution
├── docker/
│   ├── spark/                      # Custom Spark 3.5 + Delta 3.3 + Hadoop AWS image
│   └── runner/                     # Python + PySpark + DuckDB + dbt execution container
├── src/
│   ├── spark_session.py            # Shared Delta Lake + MinIO S3A SparkSession builder
│   ├── ingestion/
│   │   └── ingest_bronze.py        # Raw CSVs -> MinIO Delta Bronze layer
│   ├── transformation/
│   │   └── silver_transforms.py    # Bronze -> Typed, deduplicated Silver Delta layer
│   └── serving/
│       └── export_gold_to_pg.py    # Syncs DuckDB Gold marts -> PostgreSQL gold schema
├── dbt_olist/
│   ├── dbt_project.yml
│   ├── profiles.yml                # DuckDB S3/Delta secret configuration
│   └── models/
│       ├── staging/                # Zero-copy views via DuckDB delta_scan()
│       ├── intermediate/           # Order-grain financial, logistics & review enrichment
│       └── marts/
│           ├── core/               # dim_customers, dim_products, dim_sellers, fct_orders
│           └── analytics/          # mart_seller_performance, mart_monthly_cohort_retention
└── tests/
    └── test_silver_quality.py      # End-to-end Pytest data quality suite
```

## Quick Start

1. **Configure environment variables:**
   ```bash
   cp .env.example .env
   ```

2. **Download the dataset:**
   Download the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle and place all 9 `.csv` files inside `data/raw/`.

3. **Build and start the containerized stack:**
   ```bash
   docker compose up -d --build
   ```

4. **Run the end-to-end Medallion pipeline:**
   ```bash
   # Bronze Ingestion (CSV -> Delta Lake)
   docker compose exec analytics-runner python3 /workspace/src/ingestion/ingest_bronze.py

   # Silver Transformations (Cleansing, Typing, Deduplication)
   docker compose exec analytics-runner python3 /workspace/src/transformation/silver_transforms.py

   # Gold Dimensional Modeling & dbt Tests (DuckDB)
   docker compose exec -w /workspace/dbt_olist analytics-runner dbt build --profiles-dir .

   # Export Gold Marts to PostgreSQL
   docker compose exec analytics-runner python3 /workspace/src/serving/export_gold_to_pg.py
   ```

5. **Run automated data quality tests:**
   ```bash
   docker compose exec analytics-runner pytest -v /workspace/tests
   ```

## Service Endpoints & Credentials

* **MinIO Object Storage Console:** `http://localhost:9001` (`minioadmin` / `minioadmin123`)
* **Apache Spark Master Web UI:** `http://localhost:8081`
* **PostgreSQL Serving Warehouse:** `localhost:5432` (Database: `olist_dw`, Schema: `gold`, User: `olist_user`, Password: `olist_pass`)

## Sample Analytical Queries (PostgreSQL `gold` Schema)

**Top 5 Revenue-Generating Sellers with On-Time Delivery Rate:**
```sql
SELECT
    seller_id,
    seller_city,
    seller_state,
    total_orders,
    ROUND(total_gmv, 2) AS total_gmv_brl,
    avg_seller_review_score,
    on_time_delivery_pct
FROM gold.mart_seller_performance
WHERE total_orders >= 50
ORDER BY total_gmv DESC
LIMIT 5;
```

**Monthly Customer Cohort Retention (First 6 Months):**
```sql
SELECT
    cohort_month,
    cohort_size,
    month_number,
    active_customers,
    retention_rate_pct
FROM gold.mart_monthly_cohort_retention
WHERE month_number <= 6
ORDER BY cohort_month, month_number;
```