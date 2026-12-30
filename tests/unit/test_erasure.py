"""Tests of the erasure script: real SQL conditions on Spark, order and safety checks on a fake warehouse."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

from erase_cardholder import IN_BRONZE, Erasure, ErasureError  # noqa: E402

CARD = "4111111111111111"


class FakeWarehouse:
    """Holds a number of matching rows per table and records the statements."""

    def __init__(self, raw=3, valid=2, quarantine=1, silver=2, engineer="true", not_in_silver=0, stuck=False):
        self.rows = {
            "raw_transactions": raw,
            "bronze_transactions": valid,
            "bronze_transactions_quarantine": quarantine,
            "silver_transactions": silver,
        }
        self.engineer, self.not_in_silver, self.stuck = engineer, not_in_silver, stuck
        self.cards, self.tokens = 10, 10
        self.statements = []

    def __call__(self, sql, parameters):
        self.statements.append((sql, parameters))
        words = sql.split()
        if "is_account_group_member" in sql:
            return [[self.engineer]]
        if "ANTI JOIN" in sql:
            return [[str(self.not_in_silver)]]
        if "DISTINCT cc_num" in sql:
            return [[str(self.cards)]]
        if "cardholder_360" in sql:
            return [[str(self.tokens)]]
        if words[0] == "SELECT":
            return [[str(self.rows[words[3].split(".")[-1]])]]
        if words[0] == "MERGE" and not self.stuck:
            self.rows[words[2].split(".")[-1]] = 0
        return []

    def changes(self):
        words = [s.split() for s, _ in self.statements if not s.startswith("SELECT")]
        return [f"{w[0]} {w[2].split('.')[-1]}" for w in words if "erasure_request" not in w[2] and w[0] != "DROP"]


def erasure(warehouse, card=CARD):
    return Erasure(warehouse, "c", "dev", card, "REQ-1")


def test_bronze_condition_finds_the_card_and_only_this_card(spark):
    df = spark.createDataFrame(
        [
            ("same", CARD, None),
            ("spaces", f" {CARD} ", None),
            ("rescued", None, f'{{"cc_num":"{CARD}"}}'),
            ("other", "4222222222222222", None),
            ("longer number", None, f'{{"x":"9{CARD}"}}'),
            ("empty", None, None),
        ],
        "id string, cc_num string, _rescued_data string",
    )
    df.createOrReplaceTempView("erasure_input")
    found = spark.sql(f"SELECT id FROM erasure_input WHERE {IN_BRONZE.format(card=':card')}", args={"card": CARD}).collect()
    assert {r.id for r in found} == {"same", "spaces", "rescued"}


def test_every_table_is_deleted_and_purged_upstream_first():
    warehouse = FakeWarehouse()
    erasure(warehouse).execute()
    expected = ["INSERT erasure_log"]
    for table in ("raw_transactions", "bronze_transactions", "bronze_transactions_quarantine", "silver_transactions"):
        expected += [f"MERGE {table}", f"REORG {table}", "INSERT erasure_log"]
    assert warehouse.changes() == expected


def test_every_table_that_holds_the_card_number_is_covered(load_pipeline):
    dlt = load_pipeline("bronze/ingest.py")
    covered = {t.split(".")[-1] for t in erasure(FakeWarehouse()).targets}
    assert covered == set(dlt.functions) | {"silver_transactions"}


def test_the_card_number_never_appears_in_a_statement_or_in_the_log():
    warehouse = FakeWarehouse()
    erasure(warehouse).execute()
    changes = [(sql, p) for sql, p in warehouse.statements if not sql.startswith("SELECT")]
    assert not any(CARD in sql for sql, _ in warehouse.statements)
    # Only the temporary table receives the number, and it is dropped at the end.
    receivers = [sql.split()[2] for sql, p in changes if CARD in p.values()]
    assert receivers == ["c.bronze_dev.erasure_request_req_1"]
    assert changes[-1][0] == "DROP TABLE IF EXISTS c.bronze_dev.erasure_request_req_1"


@pytest.mark.parametrize(
    "state",
    [{"engineer": "false"}, {"raw": 4}, {"not_in_silver": 1}],
    ids=["masked identity", "bronze is late", "silver is late"],
)
def test_nothing_changes_when_the_erasure_is_not_safe(state):
    warehouse = FakeWarehouse(**state)
    with pytest.raises(ErasureError):
        erasure(warehouse).execute()
    assert warehouse.changes() == []


def test_an_interrupted_erasure_can_be_run_again():
    warehouse = FakeWarehouse(raw=0, valid=0, quarantine=1, silver=2)
    erasure(warehouse).execute()
    assert set(warehouse.rows.values()) == {0}


def test_rows_that_stay_are_reported():
    warehouse = FakeWarehouse(stuck=True)
    with pytest.raises(ErasureError, match="still in"):
        erasure(warehouse).execute()
    assert warehouse.statements[-1][0].startswith("DROP TABLE")


def test_verification_fails_until_gold_is_refreshed():
    warehouse = FakeWarehouse(raw=0, valid=0, quarantine=0, silver=0)
    warehouse.tokens = 11
    assert "refresh Gold" in erasure(warehouse).verify()[0]
    assert warehouse.changes() == []
    warehouse.tokens = 10
    assert erasure(warehouse).verify() == []
    assert warehouse.changes() == ["INSERT erasure_log"]


@pytest.mark.parametrize("card", ["", "4111 1111", "%", "1' OR '1'='1"])
def test_bad_card_numbers_are_refused(card):
    with pytest.raises(ErasureError):
        erasure(FakeWarehouse(), card)


def test_streams_continue_after_a_deletion_in_their_source(load_pipeline, spark):
    empty = spark.createDataFrame([], "cc_num string")
    silver = load_pipeline("silver/transform.py", {"bronze_transactions": empty})
    silver.functions["bronze_transactions_view"]()
    bronze = load_pipeline("bronze/ingest.py", {"raw_transactions": empty})
    bronze.namespace["new_raw_rows"]()
    for reads in (silver.stream_reads, bronze.stream_reads):
        assert [o.get("skipChangeCommits") for o in reads.values()] == ["true"]


def test_table_statistics_never_hold_personal_data(load_pipeline):
    """Delta keeps the lowest and highest value of each listed column in the table log."""
    personal = {"cc_num", "first", "last", "cardholder_name", "street", "zip", "dob", "lat", "long", "_rescued_data"}
    tables = {**load_pipeline("bronze/ingest.py").properties, **load_pipeline("silver/transform.py").properties}
    tables = {name: p for name, p in tables.items() if not name.endswith("_view")}
    assert len(tables) == 4
    for properties in tables.values():
        columns = set(properties["delta.dataSkippingStatsColumns"].split(","))
        assert columns and not columns & personal
