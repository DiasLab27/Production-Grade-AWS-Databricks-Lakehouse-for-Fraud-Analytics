"""Consistency of names between the bundle, the SQL scripts, the tests and the pipelines."""
import re
from pathlib import Path

import yaml
from quality_gate import CRITICAL_EXPECTATIONS

ROOT = Path(__file__).parents[2]


def bundle_files():
    return [ROOT / "databricks/bundle.yml", *sorted((ROOT / "databricks/resources").rglob("*.yml"))]


def test_every_bundle_variable_is_declared():
    declared = set(yaml.safe_load(bundle_files()[0].read_text())["variables"])
    used = {v for f in bundle_files() for v in re.findall(r"\$\{var\.(\w+)\}", f.read_text())}
    assert used == declared


def test_sql_scripts_only_use_known_parameters():
    for script in (ROOT / "governance").glob("*.sql"):
        text = script.read_text()
        assert set(re.findall(r"\$\{(\w+)\}", text)) <= {"catalog_name", "schema_prefix"}
        assert not re.search(r"\b(bronze|silver|gold)_main\b", text), "schema names must use ${schema_prefix}"


def test_critical_expectations_exist_in_bronze(load_pipeline):
    dlt = load_pipeline("bronze/ingest.py")
    assert set(dlt.expectations["bronze_transactions"]) >= CRITICAL_EXPECTATIONS
