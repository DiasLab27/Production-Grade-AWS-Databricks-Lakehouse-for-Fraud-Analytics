"""Helpers for the tests that need a live workspace."""
import os

import pytest


def missing(reason: str):
    """Skip on a laptop. Fail in the delivery pipeline, where a skipped test would hide a problem."""
    if os.environ.get("LIVE_TESTS_REQUIRED") == "true":
        pytest.fail(reason)
    pytest.skip(reason)


def get_env(key: str) -> str:
    value = os.environ.get(key)
    if not value:
        missing(f"Environment variable {key} not set")
    return value


def workspace_client():
    """Any authentication of the Databricks SDK works. No token is needed in the pipeline."""
    get_env("DATABRICKS_HOST")
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()
