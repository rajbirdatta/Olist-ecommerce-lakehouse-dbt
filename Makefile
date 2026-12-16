.PHONY: build up down logs ps shell ingest silver dbt-deps dbt-build export-pg pipeline test clean

# Build Docker images
build:
	docker compose build

# Start all services in detached mode
up:
	docker compose up -d

# Stop and remove containers
down:
	docker compose down

# View live logs across services
logs:
	docker compose logs -f

# Check container health and status
ps:
	docker compose ps

# Open an interactive bash shell inside the analytics runner
shell:
	docker compose exec analytics-runner bash

# Step 1: Ingest raw CSVs -> MinIO Delta Bronze
ingest:
	docker compose exec analytics-runner python3 /workspace/src/ingestion/ingest_bronze.py

# Step 2: Transform Bronze -> Clean Typed Delta Silver
silver:
	docker compose exec analytics-runner python3 /workspace/src/transformation/silver_transforms.py

# Step 3: Install dbt packages & run dbt build (DuckDB -> Gold)
dbt-deps:
	docker compose exec -w /workspace/dbt_olist analytics-runner dbt deps

dbt-build:
	docker compose exec -w /workspace/dbt_olist analytics-runner dbt build --profiles-dir .

# Step 4: Export Gold marts to PostgreSQL for BI serving
export-pg:
	docker compose exec analytics-runner python3 /workspace/src/serving/export_gold_to_pg.py

# Run the full end-to-end Lakehouse pipeline
pipeline: ingest silver dbt-build export-pg

# Run PySpark data quality tests
test:
	docker compose exec analytics-runner pytest /workspace/tests

# Full teardown including volumes (Warning: wipes MinIO & Postgres data)
clean:
	docker compose down -v