"""
Erase one cardholder from the Bronze and Silver tables (right to erasure).

  python scripts/erase_cardholder.py --catalog lakehouse_catalog_dev --prefix dev --request-id REQ-1

Without another option, nothing is changed: the script counts the rows and lists the source files.
  --execute   delete the rows, table by table, and write each step to audit.erasure_log
  --verify    after the Gold refresh, check that nothing is left

The card number is typed at a hidden prompt. It is never an argument, never printed and never logged.
Needs DATABRICKS_HOST, any authentication of the Databricks SDK, and DATABRICKS_SQL_WAREHOUSE_ID.
The full procedure is in governance/erasure_procedure.md.
"""
import argparse
import getpass
import os
import re
import sys
import time

NAME = re.compile(r"[a-z][a-z0-9_]*")
CARD = re.compile(r"\d{8,19}")
REQUEST_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
ENGINEERS = "data-engineering"

# {card} is a query parameter in a SELECT, and a column of the temporary table in a MERGE.
IN_SILVER = "trim(cc_num) = {card}"
# A badly formed row can hold the number in the rescue column, as a whole number.
IN_BRONZE = "(trim(cc_num) = {card} OR regexp_like(_rescued_data, concat('(^|[^0-9])', {card}, '([^0-9]|$)')))"


class ErasureError(Exception):
    """The erasure cannot continue safely."""


class Erasure:
    """`run(sql, parameters)` executes one statement and returns its rows."""

    def __init__(self, run, catalog, prefix, card, request_id):
        for name in (catalog, prefix):
            if not NAME.fullmatch(name):
                raise ErasureError(f"unexpected name: {name!r}")
        if not CARD.fullmatch(card):
            raise ErasureError("the card number must have 8 to 19 digits, without spaces")
        if not REQUEST_ID.fullmatch(request_id):
            raise ErasureError("the request ID accepts letters, digits, '-' and '_' only")
        self.run, self.card, self.request_id = run, card, request_id
        bronze, silver = f"{catalog}.bronze_{prefix}", f"{catalog}.silver_{prefix}"
        self.raw = f"{bronze}.raw_transactions"
        self.valid = f"{bronze}.bronze_transactions"
        self.quarantine = f"{bronze}.bronze_transactions_quarantine"
        self.silver = f"{silver}.silver_transactions"
        self.gold = f"{catalog}.gold_{prefix}.cardholder_360"
        self.log_table = f"{catalog}.audit.erasure_log"
        # Upstream first: a table is never refilled from a table that still holds the rows.
        self.targets = {
            self.raw: IN_BRONZE,
            self.valid: IN_BRONZE,
            self.quarantine: IN_BRONZE,
            self.silver: IN_SILVER,
        }
        # Delta writes the condition of a deletion in the history of the table. The number therefore
        # goes through a temporary table, otherwise the erasure itself would leave it there.
        self.request_table = f"{bronze}.erasure_request_{re.sub('[^a-z0-9]', '_', request_id.lower())}"

    def value(self, sql, **parameters):
        return self.run(sql, parameters)[0][0]

    def count(self, table):
        condition = self.targets[table].format(card=":card")
        return int(self.value(f"SELECT count(*) FROM {table} WHERE {condition}", card=self.card))

    def counts(self):
        return {table: self.count(table) for table in self.targets}

    def source_files(self):
        """Files that hold the card. Read them before the deletion: the list comes from the raw table."""
        rows = self.run(
            f"SELECT DISTINCT _source_file FROM {self.raw} WHERE {IN_BRONZE.format(card=':card')} ORDER BY 1",
            {"card": self.card},
        )
        return [row[0] for row in rows]

    def check_identity(self):
        """With masked card numbers, the search finds nothing and the erasure looks complete."""
        member = self.value(f"SELECT is_account_group_member('{ENGINEERS}')")
        if str(member).lower() != "true":
            raise ErasureError(f"run this as a member of {ENGINEERS}: other identities see masked numbers")

    def check_pipelines_caught_up(self, counts):
        """A row that is not copied yet would come back in the next table after the deletion."""
        waiting = counts[self.raw] - counts[self.valid] - counts[self.quarantine]
        not_in_silver = int(
            self.value(
                f"SELECT count(*) FROM {self.valid} b LEFT ANTI JOIN {self.silver} s "
                f"ON b.trans_num = s.trans_num WHERE {IN_BRONZE.format(card=':card')}",
                card=self.card,
            )
        )
        # After an interrupted erasure the first tables are already empty: this is not a delay.
        if waiting > 0 or (not_in_silver > 0 and counts[self.raw] > 0):
            raise ErasureError("some rows are not in Silver yet: run the daily job first, then start again")

    def log(self, step, table, rows):
        self.run(
            f"INSERT INTO {self.log_table} "
            "SELECT :request_id, :step, :table_name, CAST(:row_count AS BIGINT), current_user(), current_timestamp()",
            {"request_id": self.request_id, "step": step, "table_name": table, "row_count": str(rows)},
        )

    def execute(self):
        self.check_identity()
        counts = self.counts()
        self.check_pipelines_caught_up(counts)
        # Written first: without a working log, nothing is deleted.
        self.log("started", None, sum(counts.values()))
        self.run(f"DROP TABLE IF EXISTS {self.request_table}", {})
        self.run(f"CREATE TABLE {self.request_table} (card STRING) USING DELTA", {})
        try:
            self.run(f"INSERT INTO {self.request_table} SELECT :card", {"card": self.card})
            for table in self.targets:
                self.erase(table, counts[table])
        finally:
            self.run(f"DROP TABLE IF EXISTS {self.request_table}", {})
        return counts

    def erase(self, table, expected):
        condition = self.targets[table].format(card="request.card")
        self.run(
            f"MERGE INTO {table} USING {self.request_table} AS request ON {condition} WHEN MATCHED THEN DELETE", {}
        )
        # Rewrites the files where the rows are only marked as deleted.
        self.run(f"REORG TABLE {table} APPLY (PURGE)", {})
        left = self.count(table)
        if left:
            raise ErasureError(f"{left} rows are still in {table}: is a pipeline running?")
        self.log("deleted", table, expected)

    def verify(self):
        self.check_identity()
        problems = [f"{rows} rows in {table}" for table, rows in self.counts().items() if rows]
        cards = int(self.value(f"SELECT count(DISTINCT cc_num) FROM {self.silver}"))
        tokens = int(self.value(f"SELECT count(*) FROM {self.gold}"))
        if cards != tokens:
            problems.append(f"{tokens} cardholders in Gold for {cards} in Silver: refresh Gold")
        if not problems:
            self.log("verified", None, 0)
        return problems


def warehouse_runner():
    """Run statements on a SQL warehouse and wait for the end of long ones."""
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementParameterListItem, StatementState

    w = WorkspaceClient()
    warehouse = os.environ["DATABRICKS_SQL_WAREHOUSE_ID"]

    def run(sql, parameters):
        items = [StatementParameterListItem(name=k, value=v, type="STRING") for k, v in parameters.items()]
        result = w.statement_execution.execute_statement(sql, warehouse, parameters=items, wait_timeout="50s")
        while result.status.state in (StatementState.PENDING, StatementState.RUNNING):
            time.sleep(5)
            result = w.statement_execution.get_statement(result.statement_id)
        if result.status.state != StatementState.SUCCEEDED:
            reason = result.status.error.message if result.status.error else result.status.state.value
            raise ErasureError(f"{sql.split(' WHERE ')[0]}: {reason}")
        if result.manifest and (result.manifest.total_chunk_count or 0) > 1:
            raise ErasureError("the result is too long to be read at once")
        return (result.result.data_array if result.result else None) or []

    return run


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--request-id", required=True, help="reference of the request, without personal data")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute", action="store_true")
    mode.add_argument("--verify", action="store_true")
    args = parser.parse_args()

    try:
        card = getpass.getpass("Card number (hidden): ").strip()
        erasure = Erasure(warehouse_runner(), args.catalog, args.prefix, card, args.request_id)
        if args.verify:
            problems = erasure.verify()
            print("\n".join(problems) or "Nothing left in Bronze and Silver, and Gold is up to date.")
            return 1 if problems else 0
        if args.execute:
            for table, rows in erasure.execute().items():
                print(f"{rows:>8} rows deleted from {table}")
            print("Next: rewrite the source files, refresh Gold, then run --verify.")
            return 0
        erasure.check_identity()
        for table, rows in erasure.counts().items():
            print(f"{rows:>8} rows in {table}")
        print("Source files to rewrite (keep this list, it cannot be rebuilt after the deletion):")
        print("\n".join(erasure.source_files()) or "none")
        return 0
    except ErasureError as error:
        print(f"Stopped: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
