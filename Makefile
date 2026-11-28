.DEFAULT_GOAL := help
-include .env

# Databricks CLI profile for the Free Edition workspace (see databricks.yml).
DATABRICKS_PROFILE ?= gridprice
export DATABRICKS_PROFILE

.PHONY: help install lint format test cov audit check fetch-prices test-entsoe test-databricks twin-up twin-smoke twin-down catalogs ci-identity rotate-ci-secret validate deploy-dev deploy-prod

help: ## Show available targets
	@grep -E '^[a-z-]+:.*## ' $(firstword $(MAKEFILE_LIST)) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

install: ## Install dependencies with uv
	uv sync

lint: ## Check code style, lint rules and types
	uv run ruff check .
	uv run ruff format --check .
	uv run mypy

format: ## Apply formatting and safe lint fixes
	uv run ruff check --fix .
	uv run ruff format .

test: ## Run unit tests
	uv run pytest

cov: ## Run unit tests with a coverage report
	uv run pytest --cov

test-entsoe: ## Run the tests that call the live ENTSO-E API (needs ENTSOE_API_KEY in .env)
	ENTSOE_API_KEY=$(ENTSOE_API_KEY) uv run pytest -m entsoe

test-databricks: ## Run the tests that use Databricks Connect on serverless (profile $(DATABRICKS_PROFILE))
	uv run pytest -m databricks

fetch-prices: ## Fetch day-ahead prices into landing/ (DATE=YYYY-MM-DD, default tomorrow)
	ENTSOE_API_KEY=$(ENTSOE_API_KEY) uv run python -m gridprice.ingestion.entsoe $(if $(DATE),--date $(DATE))

audit: ## Check dependencies for known vulnerabilities and the repo for secrets
	uv export --format requirements-txt --no-emit-project --no-dev -q | uvx pip-audit -r /dev/stdin --disable-pip --require-hashes
	gitleaks git --no-banner .

check: lint cov audit ## Run every quality check

TWIN := docker compose -f infra/compose/compose.yml

twin-up: ## Start the open-source twin's Unity Catalog OSS (http://localhost:8090)
	mkdir -p .twin/warehouse
	$(TWIN) up -d --wait uc

twin-smoke: twin-up ## Spark writes and reads a Delta table registered in Unity Catalog OSS
	$(TWIN) run --rm --service-ports spark smoke.py

twin-down: ## Stop the twin (the catalog and table files are kept)
	$(TWIN) --profile jobs down

catalogs: ## Create the dev and prod catalogs (once, before the first deploy)
	infra/databricks/run-sql.sh infra/databricks/catalogs.sql

ci-identity: ## Create the gridprice-ci service principal that GitHub Actions signs in as
	infra/databricks/ci-identity.sh

rotate-ci-secret: ## New OAuth secret for gridprice-ci, stored as GitHub secrets (run on purpose)
	infra/databricks/rotate-ci-secret.sh

validate: ## Validate the bundle for both targets
	databricks bundle validate --strict -t dev -p $(DATABRICKS_PROFILE)
	databricks bundle validate --strict -t prod -p $(DATABRICKS_PROFILE)

deploy-dev: ## Deploy the bundle to the dev target
	databricks bundle deploy -t dev -p $(DATABRICKS_PROFILE)

deploy-prod: ## Deploy the bundle to the prod target
	databricks bundle deploy -t prod -p $(DATABRICKS_PROFILE)
