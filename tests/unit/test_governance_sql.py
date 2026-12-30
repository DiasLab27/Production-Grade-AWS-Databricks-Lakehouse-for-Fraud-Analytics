"""Tests of the governance scripts, as they are sent to the workspace."""
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

from apply_sql import statements  # noqa: E402

KEYWORDS = ("CREATE ", "COMMENT ON ", "GRANT ", "ALTER ")


@pytest.mark.parametrize("script", sorted((ROOT / "governance").glob("*.sql")), ids=lambda p: p.name)
def test_script_contains_only_complete_sql_statements(script):
    result = statements(script.read_text(), "lakehouse_catalog_dev", "dev")
    assert result
    for sql in result:
        assert sql.startswith(KEYWORDS), sql[:80]
        assert sql.count("(") == sql.count(")")
        assert "$" not in sql
        assert "lakehouse_catalog_dev" in sql


def test_only_engineers_can_read_bronze():
    sql = "\n".join(statements((ROOT / "governance/grants.sql").read_text(), "c", "dev"))
    assert set(re.findall(r"ON SCHEMA c\.bronze_dev TO `([\w-]+)`", sql)) == {"data-engineering"}


def test_unexpected_names_are_refused():
    with pytest.raises(ValueError):
        statements("SELECT 1", "x; DROP CATALOG y", "dev")
