.DEFAULT_GOAL := help
-include .env

.PHONY: help install lint format test cov audit check fetch-prices test-entsoe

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

fetch-prices: ## Fetch day-ahead prices into landing/ (DATE=YYYY-MM-DD, default tomorrow)
	ENTSOE_API_KEY=$(ENTSOE_API_KEY) uv run python -m gridprice.ingestion.entsoe $(if $(DATE),--date $(DATE))

audit: ## Check dependencies for known vulnerabilities and the repo for secrets
	uv export --format requirements-txt --no-emit-project --no-dev -q | uvx pip-audit -r /dev/stdin --disable-pip --require-hashes
	gitleaks git --no-banner .

check: lint cov audit ## Run every quality check
