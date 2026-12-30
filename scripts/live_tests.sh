#!/usr/bin/env bash
# Data quality gate, then integration tests, on a deployed target.
#   scripts/live_tests.sh dev
# Host and pipeline IDs come from the bundle. A missing setting fails instead of being skipped.
set -euo pipefail
target="${1:?usage: scripts/live_tests.sh <target>}"
cd "$(dirname "${BASH_SOURCE[0]}")/.."

summary=$(cd databricks && databricks bundle summary -t "$target" --output json)
read_json() { jq -er "$1" <<<"$summary"; }

DATABRICKS_HOST=$(read_json .workspace.host)
DATABRICKS_PIPELINE_BRONZE_ID=$(read_json .resources.pipelines.bronze_pipeline.id)
DATABRICKS_PIPELINE_SILVER_ID=$(read_json .resources.pipelines.silver_pipeline.id)
DATABRICKS_PIPELINE_GOLD_ID=$(read_json .resources.pipelines.gold_pipeline.id)
export DATABRICKS_HOST DATABRICKS_PIPELINE_BRONZE_ID DATABRICKS_PIPELINE_SILVER_ID DATABRICKS_PIPELINE_GOLD_ID
export LIVE_TESTS_REQUIRED=true

# The gate reads the run that the delivery has just made, before the integration tests start new ones.
pytest tests/data_quality -v
pytest tests/integration -v --timeout=1800
