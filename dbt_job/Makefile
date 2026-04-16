DIST_DIR := dist

.PHONY: .env-dev .env-prod .env-local models clean-all

.env-dev:
	@echo "Exporting dev environment variables..."
	@echo 'export DBT_ENV=dev' > .env
	@echo 'export DBT_BRONZE_SCHEMA=bronze_dev' >> .env
	@echo 'export DBT_SILVER_SCHEMA=silver_dev' >> .env
	@echo 'export DBT_GOLD_SCHEMA=gold_dev' >> .env

.env-prod:
	@echo "Exporting prod environment variables..."
	@echo 'export DBT_ENV=prod' > .env
	@echo 'export DBT_BRONZE_SCHEMA=bronze_prod' >> .env
	@echo 'export DBT_SILVER_SCHEMA=silver_prod' >> .env
	@echo 'export DBT_GOLD_SCHEMA=gold_prod' >> .env

.env-local:
	@echo "Exporting local environment variables..."
	@echo 'export DBT_ENV=local' > .env
	@echo 'export DBT_BRONZE_SCHEMA=bronze_dev' >> .env
	@echo 'export DBT_SILVER_SCHEMA=silver_dev' >> .env
	@echo 'export DBT_GOLD_SCHEMA=gold_dev' >> .env

# Usage: make models models="gold.gam_web_kpis_daily"
models:
	@set -a && . ./.env && set +a && \
	export DBT_MODELS=$(models) && \
	python dbt_runner.py

clean:
	@echo "Cleaning build artifacts..."
	rm -rf build $(DIST_DIR) *.egg-info

clean-cache:
	@echo "Cleaning Python cache files..."
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	find . -type f -name "*.pyo" -delete

clean-local:
	@echo "Cleaning local directories..."
	rm -rf metastore_db
	rm -rf bronze
	rm -rf spark-warehouse
	rm -rf derby.log
	rm -rf artifacts
	rm -rf .sonar

clean-all: clean clean-cache clean-local
	@echo "Deep cleaning..."
	rm -rf .pytest_cache .coverage .mypy_cache .tox
	rm -rf dbt_job/derby.log dbt_job/metastore_db dbt_job/spark-warehouse dbt_job/logs dbt_job/artifacts dbt_job/target

# clean-all:
# 	@echo "Cleaning up environment and cache files..."
# 	@rm -f .env
# 	@find . -type d -name "__pycache__" -exec rm -rf {} +
# 	@rm -rf target logs dbt_modules
# 	@echo "Cleanup completed successfully."
