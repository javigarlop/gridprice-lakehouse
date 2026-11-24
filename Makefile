.DEFAULT_GOAL := help
-include .env

.PHONY: help install lint format test cov audit check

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

audit: ## Check dependencies for known vulnerabilities and the repo for secrets
	uv export --format requirements-txt --no-emit-project --no-dev -q | uvx pip-audit -r /dev/stdin --disable-pip --require-hashes
	gitleaks git --no-banner .

check: lint cov audit ## Run every quality check
