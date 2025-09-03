.PHONY: help install test lint format clean up down reset

help: ## Show this help message
	@echo "NYC Taxi ETL - Available commands:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

install: ## Install dependencies
	poetry install
	# Alternative: pip install -r requirements.txt

install-dev: ## Install development dependencies
	poetry install --with dev

test: ## Run tests
	pytest

test-cov: ## Run tests with coverage
	pytest --cov=nyc_taxi_etl --cov-report=html

lint: ## Run linting
	black --check nyc_taxi_etl tests
	isort --check-only nyc_taxi_etl tests
	flake8 nyc_taxi_etl tests

format: ## Format code
	black nyc_taxi_etl tests
	isort nyc_taxi_etl tests

clean: ## Clean up generated files
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	find . -type d -name "*.egg-info" -exec rm -rf {} +
	rm -rf .pytest_cache
	rm -rf htmlcov
	rm -rf .coverage

up: ## Start PostgreSQL database
	docker-compose up -d
	@echo "Waiting for database to be ready..."
	@sleep 10
	@echo "Database is ready!"

down: ## Stop PostgreSQL database
	docker-compose down

reset: ## Reset database (WARNING: deletes all data)
	docker-compose down -v
	docker-compose up -d
	@echo "Database reset complete!"

logs: ## Show database logs
	docker-compose logs -f postgres

etl: ## Run ETL pipeline (example: make etl MONTHS="2023-01..2023-03")
	python -m nyc_taxi_etl.cli run --months $(MONTHS)

dq: ## Run data quality checks
	python -m nyc_taxi_etl.cli dq

report: ## Generate reports
	python -m nyc_taxi_etl.cli report

notebook: ## Start Jupyter notebook
	jupyter notebook

all: install up ## Install dependencies and start database
