"""Release gate on the data quality results of a pipeline update."""
from __future__ import annotations

# Rules that must have no failure at all. Names come from databricks/src/bronze/ingest.py.
CRITICAL_EXPECTATIONS = {"valid_trans_num", "valid_cc_num"}
# Highest accepted failure rate of the other rules.
MAX_FAILURE_RATE = 0.01


def latest_results(events: list[dict]) -> dict[str, tuple[int, int]]:
    """Return {expectation: (passed, failed)} for the most recent update.

    `events` is the pipeline event log, most recent first, as returned by the REST API.
    """
    update_id = next(
        (e["origin"]["update_id"] for e in events if e.get("origin", {}).get("update_id")), None
    )
    results: dict[str, tuple[int, int]] = {}
    for event in events:
        if event.get("event_type") != "flow_progress":
            continue
        if event.get("origin", {}).get("update_id") != update_id:
            continue
        progress = event.get("details", {}).get("flow_progress", {})
        for item in progress.get("data_quality", {}).get("expectations", []):
            passed, failed = results.get(item["name"], (0, 0))
            results[item["name"]] = (
                passed + int(item.get("passed_records", 0)),
                failed + int(item.get("failed_records", 0)),
            )
    return results


def violations(results: dict[str, tuple[int, int]]) -> list[str]:
    """List the reasons to stop a release. An absent critical rule is one of them."""
    problems = [f"critical rule '{name}' was not evaluated" for name in sorted(CRITICAL_EXPECTATIONS - set(results))]
    for name, (passed, failed) in sorted(results.items()):
        total = passed + failed
        if name in CRITICAL_EXPECTATIONS:
            if failed:
                problems.append(f"critical rule '{name}' has {failed} failures")
        elif total and failed / total > MAX_FAILURE_RATE:
            problems.append(f"rule '{name}' fails on {failed / total:.2%} of rows")
    return problems
