"""
Data Quality tests – validate DLT Expectation outputs after a pipeline run.

These tests query the DLT event log to assert that data quality metrics
remain within acceptable thresholds.  Run against a live Databricks workspace
after executing the pipeline.

Pre-requisites:
  - DATABRICKS_HOST and DATABRICKS_TOKEN environment variables set
  - Pipeline must have completed at least one run
"""
import os
import pytest

try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service import pipelines as dlt_svc

    SDK_AVAILABLE = True
except ImportError:
    SDK_AVAILABLE = False

# Max acceptable failure rate (1 %) for non-critical expectations
MAX_FAILURE_RATE = 0.01
# Critical expectations must have 0 failures
CRITICAL_EXPECTATIONS = {"valid_transaction_id", "valid_customer_id"}


@pytest.fixture(scope="session")
def w():
    if not SDK_AVAILABLE:
        pytest.skip("databricks-sdk not installed – skipping live DQ tests")
    host = os.environ.get("DATABRICKS_HOST")
    token = os.environ.get("DATABRICKS_TOKEN")
    if not host or not token:
        pytest.skip("DATABRICKS_HOST / DATABRICKS_TOKEN not set")
    return WorkspaceClient(host=host, token=token)


@pytest.fixture(scope="session")
def bronze_pipeline_id(w):
    """Resolve the bronze pipeline ID by name."""
    for p in w.pipelines.list_pipelines():
        if "bronze" in p.name.lower():
            return p.pipeline_id
    pytest.skip("Bronze pipeline not found in workspace")


@pytest.fixture(scope="session")
def latest_update_id(w, bronze_pipeline_id):
    updates = list(w.pipelines.list_pipeline_events(pipeline_id=bronze_pipeline_id))
    update_ids = [e.origin.update_id for e in updates if e.origin and e.origin.update_id]
    if not update_ids:
        pytest.skip("No pipeline updates found")
    return update_ids[0]


@pytest.fixture(scope="session")
def dq_events(w, bronze_pipeline_id, latest_update_id):
    events = w.pipelines.list_pipeline_events(pipeline_id=bronze_pipeline_id)
    return [
        e for e in events
        if e.event_type == "flow_progress"
        and e.details
        and hasattr(e.details, "flow_progress")
        and e.details.flow_progress
        and e.details.flow_progress.data_quality
    ]


class TestBronzeDataQuality:
    def test_no_events_missing(self, dq_events):
        assert len(dq_events) > 0, "No data quality events found – pipeline may not have run"

    def test_critical_expectations_zero_failures(self, dq_events):
        for event in dq_events:
            dq = event.details.flow_progress.data_quality
            if not dq or not dq.expectations:
                continue
            for exp in dq.expectations:
                if exp.name in CRITICAL_EXPECTATIONS:
                    assert exp.failed_count == 0, (
                        f"Critical expectation '{exp.name}' had {exp.failed_count} failures"
                    )

    def test_non_critical_failure_rate_within_threshold(self, dq_events):
        for event in dq_events:
            dq = event.details.flow_progress.data_quality
            if not dq or not dq.expectations:
                continue
            for exp in dq.expectations:
                if exp.name in CRITICAL_EXPECTATIONS:
                    continue
                total = (exp.passed_count or 0) + (exp.failed_count or 0)
                if total == 0:
                    continue
                failure_rate = exp.failed_count / total
                assert failure_rate <= MAX_FAILURE_RATE, (
                    f"Expectation '{exp.name}' failure rate {failure_rate:.2%} exceeds threshold {MAX_FAILURE_RATE:.2%}"
                )
