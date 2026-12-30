"""
Data quality gate on a live workspace: reads the event log of the last Bronze update.

Needs a deployed bundle, at least one completed run, DATABRICKS_HOST and any
authentication supported by the Databricks SDK. The rules are in quality_gate.py.
"""
from live import get_env, workspace_client
from quality_gate import latest_results, violations


def test_last_bronze_update_respects_the_quality_rules():
    w = workspace_client()
    pipeline_id = get_env("DATABRICKS_PIPELINE_BRONZE_ID")
    events, query = [], {"max_results": 250}
    while True:
        page = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/events", query=query)
        events += page.get("events", [])
        if not page.get("next_page_token") or len(events) >= 5000:
            break
        query = {"page_token": page["next_page_token"]}
    assert violations(latest_results(events)) == []
