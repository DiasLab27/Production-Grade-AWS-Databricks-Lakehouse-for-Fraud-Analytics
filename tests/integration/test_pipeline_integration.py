"""
Integration tests – verify end-to-end pipeline execution via Databricks SDK.

Requires a live Databricks workspace and a deployed DABs bundle.
Set the following env vars before running:
  DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_PIPELINE_BRONZE_ID,
  DATABRICKS_PIPELINE_SILVER_ID, DATABRICKS_PIPELINE_GOLD_ID

Run with:
  pytest tests/integration/test_pipeline_integration.py -v --timeout=600
"""
import os
import time
import pytest

try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.pipelines import UpdateStateInfo

    SDK_AVAILABLE = True
except ImportError:
    SDK_AVAILABLE = False

POLL_INTERVAL_SECONDS = 30
PIPELINE_TIMEOUT_SECONDS = 600


def get_env(key: str) -> str:
    val = os.environ.get(key)
    if not val:
        pytest.skip(f"Environment variable {key} not set")
    return val


@pytest.fixture(scope="session")
def w():
    if not SDK_AVAILABLE:
        pytest.skip("databricks-sdk not installed")
    return WorkspaceClient(
        host=get_env("DATABRICKS_HOST"),
        token=get_env("DATABRICKS_TOKEN"),
    )


def wait_for_pipeline(w, pipeline_id: str, timeout: int = PIPELINE_TIMEOUT_SECONDS) -> str:
    """Trigger a pipeline update and poll until completion. Returns final state."""
    update_resp = w.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=False)
    update_id = update_resp.update_id

    deadline = time.time() + timeout
    while time.time() < deadline:
        update = w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id)
        state = update.update.state
        if state in (
            UpdateStateInfo.COMPLETED,
            UpdateStateInfo.FAILED,
            UpdateStateInfo.CANCELED,
        ):
            return state.value
        time.sleep(POLL_INTERVAL_SECONDS)

    pytest.fail(f"Pipeline {pipeline_id} did not complete within {timeout}s")


class TestBronzePipelineIntegration:
    def test_bronze_pipeline_completes_successfully(self, w):
        pipeline_id = get_env("DATABRICKS_PIPELINE_BRONZE_ID")
        state = wait_for_pipeline(w, pipeline_id)
        assert state == "COMPLETED", f"Bronze pipeline ended with state: {state}"

    def test_bronze_table_has_rows(self, w):
        pipeline_id = get_env("DATABRICKS_PIPELINE_BRONZE_ID")
        pipeline = w.pipelines.get(pipeline_id=pipeline_id)
        catalog = pipeline.spec.catalog
        target = pipeline.spec.target
        result = w.statement_execution.execute_statement(
            warehouse_id=get_env("DATABRICKS_SQL_WAREHOUSE_ID"),
            statement=f"SELECT COUNT(*) as cnt FROM {catalog}.{target}.bronze_transactions",
        )
        count = int(result.result.data_array[0][0])
        assert count > 0, "bronze_transactions table is empty after pipeline run"


class TestSilverPipelineIntegration:
    def test_silver_pipeline_completes_successfully(self, w):
        pipeline_id = get_env("DATABRICKS_PIPELINE_SILVER_ID")
        state = wait_for_pipeline(w, pipeline_id)
        assert state == "COMPLETED", f"Silver pipeline ended with state: {state}"

    def test_silver_no_null_transaction_dates(self, w):
        pipeline_id = get_env("DATABRICKS_PIPELINE_SILVER_ID")
        pipeline = w.pipelines.get(pipeline_id=pipeline_id)
        catalog = pipeline.spec.catalog
        target = pipeline.spec.target
        result = w.statement_execution.execute_statement(
            warehouse_id=get_env("DATABRICKS_SQL_WAREHOUSE_ID"),
            statement=(
                f"SELECT COUNT(*) FROM {catalog}.{target}.silver_transactions "
                "WHERE transaction_date IS NULL"
            ),
        )
        null_count = int(result.result.data_array[0][0])
        assert null_count == 0, f"Found {null_count} rows with null transaction_date in Silver"


class TestGoldPipelineIntegration:
    def test_gold_pipeline_completes_successfully(self, w):
        pipeline_id = get_env("DATABRICKS_PIPELINE_GOLD_ID")
        state = wait_for_pipeline(w, pipeline_id)
        assert state == "COMPLETED", f"Gold pipeline ended with state: {state}"

    def test_gold_daily_summary_non_empty(self, w):
        pipeline_id = get_env("DATABRICKS_PIPELINE_GOLD_ID")
        pipeline = w.pipelines.get(pipeline_id=pipeline_id)
        catalog = pipeline.spec.catalog
        target = pipeline.spec.target
        result = w.statement_execution.execute_statement(
            warehouse_id=get_env("DATABRICKS_SQL_WAREHOUSE_ID"),
            statement=f"SELECT COUNT(*) FROM {catalog}.{target}.daily_transaction_summary",
        )
        count = int(result.result.data_array[0][0])
        assert count > 0, "daily_transaction_summary Gold table is empty"
