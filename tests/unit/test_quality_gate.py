"""Tests of the data quality release gate, with events shaped like the pipeline event log."""
from quality_gate import latest_results, violations


def event(update, name, passed, failed):
    return {
        "event_type": "flow_progress",
        "origin": {"update_id": update},
        "details": {"flow_progress": {"data_quality": {"expectations": [
            {"name": name, "dataset": "bronze_transactions", "passed_records": passed, "failed_records": failed}
        ]}}},
    }


GOOD = [event("u2", "valid_trans_num", 100, 0), event("u2", "valid_cc_num", 100, 0)]


def test_clean_update_passes():
    assert violations(latest_results(GOOD)) == []


def test_critical_failure_blocks():
    assert violations(latest_results([*GOOD, event("u2", "valid_cc_num", 9, 1)]))


def test_missing_critical_rule_blocks():
    assert violations(latest_results(GOOD[:1])) == ["critical rule 'valid_cc_num' was not evaluated"]
    assert len(violations(latest_results([]))) == 2


def test_warning_rule_blocks_above_the_threshold():
    assert not violations(latest_results([*GOOD, event("u2", "valid_gender", 99, 1)]))
    assert violations(latest_results([*GOOD, event("u2", "valid_gender", 98, 2)]))


def test_older_updates_are_ignored():
    assert not violations(latest_results([*GOOD, event("u1", "valid_cc_num", 0, 50)]))
