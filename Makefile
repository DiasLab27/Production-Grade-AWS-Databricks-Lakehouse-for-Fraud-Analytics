.PHONY: help install lint test test-unit test-integration infra-init infra-plan infra-apply \
        infra-test bundle-validate bundle-deploy bundle-deploy-prod run-pipeline clean

SHELL := /bin/bash
ENV   ?= dev
# Same names as the targets of databricks/bundle.yml
CATALOG = $(if $(filter prod,$(ENV)),lakehouse_catalog,lakehouse_catalog_$(ENV))
PREFIX  = $(if $(filter prod,$(ENV)),main,$(ENV))

help:  ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-28s\033[0m %s\n", $$1, $$2}'

# ---------------------------------------------------------------------------
# Python setup
# ---------------------------------------------------------------------------
install:  ## Install all Python dependencies (including dev extras)
	pip install -e ".[dev]"

lint:  ## Run ruff linter
	ruff check databricks/src tests scripts

format:  ## Auto-fix linting issues
	ruff check --fix databricks/src tests scripts

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
test: test-unit  ## Run all tests (unit by default; set ENV=integration for live tests)

test-unit:  ## Run unit tests with coverage report
	pytest tests/unit -v --cov=databricks/src --cov-report=term-missing

test-integration:  ## Run integration tests against live Databricks workspace
	pytest tests/integration -v --timeout=600

test-dq:  ## Run Data Quality expectation tests against pipeline event logs
	pytest tests/data_quality -v

# ---------------------------------------------------------------------------
# Terraform – Infrastructure
# ---------------------------------------------------------------------------
infra-test:  ## Check the Terraform code offline (format, validate, tests)
	cd infrastructure && terraform fmt -check -recursive && terraform init -backend=false -input=false && terraform test
	for env in dev staging prod; do (cd infrastructure/envs/$$env && terraform init -backend=false -input=false && terraform validate) || exit 1; done

infra-init:  ## Initialise Terraform for the target environment
	cd infrastructure/envs/$(ENV) && terraform init

infra-plan:  ## Show Terraform plan for the target environment
	cd infrastructure/envs/$(ENV) && terraform plan -var-file=terraform.tfvars

infra-apply:  ## Apply Terraform changes for the target environment (requires confirmation)
	cd infrastructure/envs/$(ENV) && terraform apply -var-file=terraform.tfvars

infra-destroy:  ## Destroy all Terraform-managed resources (USE WITH CAUTION)
	cd infrastructure/envs/$(ENV) && terraform destroy -var-file=terraform.tfvars

# ---------------------------------------------------------------------------
# Databricks Asset Bundles
# ---------------------------------------------------------------------------
bundle-validate:  ## Validate the DABs bundle configuration
	cd databricks && databricks bundle validate -t $(ENV)

bundle-deploy:  ## Deploy the DABs bundle to the target environment (default: dev)
	cd databricks && databricks bundle deploy -t $(ENV)

bundle-deploy-prod:  ## Deploy to production (requires manual confirmation)
	@read -p "Deploy to PRODUCTION? [yes/no]: " CONFIRM && \
	[ "$$CONFIRM" = "yes" ] && cd databricks && databricks bundle deploy -t prod || echo "Cancelled."

bundle-destroy:  ## Destroy the DABs bundle in the target environment
	cd databricks && databricks bundle destroy -t $(ENV)

# ---------------------------------------------------------------------------
# Pipeline execution
# ---------------------------------------------------------------------------
run-pipeline:  ## Trigger the main lakehouse orchestration workflow
	cd databricks && databricks bundle run main_lakehouse_workflow -t $(ENV)

run-bronze:  ## Trigger only the Bronze ingestion pipeline
	cd databricks && databricks bundle run bronze_pipeline -t $(ENV)

run-silver:  ## Trigger only the Silver transformation pipeline
	cd databricks && databricks bundle run silver_pipeline -t $(ENV)

run-gold:  ## Trigger only the Gold aggregation pipeline
	cd databricks && databricks bundle run gold_pipeline -t $(ENV)

# ---------------------------------------------------------------------------
# Governance
# ---------------------------------------------------------------------------
governance-setup:  ## Apply Unity Catalog setup SQL (requires Databricks CLI configured)
	python scripts/apply_sql.py governance/unity_catalog_setup.sql --catalog $(CATALOG) --prefix $(PREFIX)

governance-grants:  ## Apply RBAC grants SQL
	python scripts/apply_sql.py governance/grants.sql --catalog $(CATALOG) --prefix $(PREFIX)

erasure-check:  ## Count the rows of one cardholder and list the source files (REQUEST=REQ-1)
	python scripts/erase_cardholder.py --catalog $(CATALOG) --prefix $(PREFIX) --request-id $(REQUEST)

erasure-run:  ## Delete one cardholder from Bronze and Silver (REQUEST=REQ-1)
	python scripts/erase_cardholder.py --catalog $(CATALOG) --prefix $(PREFIX) --request-id $(REQUEST) --execute

erasure-verify:  ## Check that nothing is left after the Gold refresh (REQUEST=REQ-1)
	python scripts/erase_cardholder.py --catalog $(CATALOG) --prefix $(PREFIX) --request-id $(REQUEST) --verify

# ---------------------------------------------------------------------------
# Clean
# ---------------------------------------------------------------------------
clean:  ## Remove Python build artifacts and test cache
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete 2>/dev/null || true
