"""
Apply a SQL script of governance/ to a workspace, through a SQL warehouse.

  python scripts/apply_sql.py governance/grants.sql --catalog lakehouse_catalog_dev --prefix dev --dry-run

Needs DATABRICKS_HOST, any authentication of the Databricks SDK, and DATABRICKS_SQL_WAREHOUSE_ID.
"""
import argparse
import os
import re
import sys
from pathlib import Path
from string import Template

NAME = re.compile(r"[a-z][a-z0-9_]*")


def statements(text: str, catalog: str, prefix: str) -> list[str]:
    """Replace the parameters, remove the comments, split on semicolons."""
    for name in (catalog, prefix):
        if not NAME.fullmatch(name):
            raise ValueError(f"unexpected name: {name!r}")
    sql = Template(text).substitute(catalog_name=catalog, schema_prefix=prefix)
    sql = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
    return [s.strip() for s in re.split(r";\s*(?:\n|$)", sql) if s.strip()]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("script", type=Path)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    todo = statements(args.script.read_text(), args.catalog, args.prefix)
    if args.dry_run:
        print(";\n\n".join(todo) + ";")
        return 0

    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementState

    w = WorkspaceClient()
    warehouse = os.environ["DATABRICKS_SQL_WAREHOUSE_ID"]
    for sql in todo:
        # One statement = one session: the scripts use full names, not USE CATALOG.
        result = w.statement_execution.execute_statement(sql, warehouse, wait_timeout="50s")
        state = result.status.state
        print(f"{state.value:<10} {sql.splitlines()[0]}")
        if state != StatementState.SUCCEEDED:
            print(result.status.error.message if result.status.error else "no result after 50 seconds", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
