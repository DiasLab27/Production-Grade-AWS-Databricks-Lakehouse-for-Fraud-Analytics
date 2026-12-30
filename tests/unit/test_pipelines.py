"""
Tests of the real pipeline files (not a copy of their logic).

The `load_pipeline` fixture executes the source file with a stand-in for `dlt`.
"""
from types import SimpleNamespace

import pytest
from pyspark.sql import functions as F

KEY = "k" * 32
AUDIT = "_ingest_ts TIMESTAMP, _source_file STRING, _source_file_ts TIMESTAMP"
CARD = "4532797154462835"


@pytest.fixture
def raw(spark, load_pipeline):
    """Build raw rows: a valid transaction, changed by the given fields."""
    schema = load_pipeline("bronze/ingest.py").namespace["RAW_SCHEMA"]
    columns = [f for f in schema.fieldNames() if f != "Unnamed: 0"]
    ddl = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in schema if f.name in columns)
    valid = {
        "trans_date_trans_time": "2019-01-01 10:00:00", "cc_num": CARD, "merchant": "M1",
        "category": " Shopping_NET ", "amt": 620.0, "first": "Ann", "last": "Lee", "gender": "f",
        "street": "1 Main St", "city": "Dallas", "state": "tx", "zip": "75001",
        "lat": 32.7, "long": -96.8, "city_pop": 1000, "job": "Nurse", "dob": "1980-01-01",
        "trans_num": "t1", "unix_time": 1, "merch_lat": 32.8, "merch_long": -96.9,
        "is_fraud": 1, "merch_zipcode": None,
    }

    def build(*changes, file_ts="2019-01-02 01:00:00"):
        rows = [tuple({**valid, **change}[c] for c in columns) for change in changes]
        return (
            spark.createDataFrame(rows, ddl)
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_file", F.lit("file.csv"))
            .withColumn("_source_file_ts", F.to_timestamp(F.lit(file_ts)))
            .withColumn("year", F.lit(2019))
            .withColumn("month", F.lit(1))
        )

    return build


BAD_ROWS = [
    ({"trans_num": None}, "valid_trans_num"),
    ({"cc_num": None}, "valid_cc_num"),
    ({"amt": None}, "positive_amount"),
    ({"amt": 0.0}, "positive_amount"),
    ({"amt": -5.0}, "positive_amount"),
    ({"trans_date_trans_time": "not a date"}, "valid_timestamp"),
    ({"trans_num": None, "amt": None}, "valid_trans_num, positive_amount"),
]


@pytest.mark.parametrize("change, reason", BAD_ROWS)
def test_rejected_row_is_quarantined_with_its_reason(raw, load_pipeline, change, reason):
    dlt = load_pipeline("bronze/ingest.py", {"raw_transactions": raw(change)})
    assert dlt.run("bronze_transactions").count() == 0
    assert [r._quarantine_reason for r in dlt.run("bronze_transactions_quarantine").collect()] == [reason]


def test_every_row_is_either_accepted_or_quarantined(raw, load_pipeline):
    changes = [change for change, _ in BAD_ROWS] + [{}, {"trans_num": "t2", "gender": "?"}]
    dlt = load_pipeline("bronze/ingest.py", {"raw_transactions": raw(*changes)})
    accepted = dlt.run("bronze_transactions").count()
    rejected = dlt.run("bronze_transactions_quarantine").count()
    assert (accepted, rejected) == (2, len(BAD_ROWS))


def silver(raw_df, load_pipeline):
    bronze = load_pipeline("bronze/ingest.py", {"raw_transactions": raw_df}).run("bronze_transactions")
    dlt = load_pipeline("silver/transform.py", {"bronze_transactions_view": bronze})
    return dlt, dlt.run("silver_transactions_enriched_view")


def test_silver_enriches_and_removes_personal_fields(raw, load_pipeline):
    dlt, df = silver(raw({}), load_pipeline)
    row = df.first()
    assert (row.category, row.state, row.gender) == ("shopping_net", "TX", "F")
    assert (row.age_years, row.is_high_value, row.is_fraud_flag) == (39, True, True)
    assert not {"first", "last", "street", "zip", "dob"} & set(df.columns)
    assert set(dlt.flows[0]["column_list"]) <= set(df.columns)


def test_correction_from_a_later_file_wins(raw, load_pipeline):
    """Same transaction ID, same transaction time: the later file must win."""
    both = raw({"amt": 10.0}).union(raw({"amt": 12.0}, file_ts="2019-01-03 01:00:00"))
    dlt, df = silver(both, load_pipeline)
    flow = dlt.flows[0]
    assert flow["keys"] == ["trans_num"]
    latest = df.orderBy(flow["sequence_by"].desc()).first()
    assert latest.amt == 12.0


@pytest.fixture
def gold(raw, load_pipeline):
    def build(*changes, key=KEY):
        _, df = silver(raw(*changes), load_pipeline)
        return load_pipeline(
            "gold/aggregate.py", {"silver_transactions_source": df}, {"card_token_key": key}
        )

    return build


def test_gold_contains_no_card_number(gold):
    dlt = gold({}, {"trans_num": "t2"}, {"trans_num": "t3", "cc_num": "38859492057661"})
    for table in ("daily_fraud_summary", "cardholder_360", "merchant_performance"):
        rows = dlt.run(table)
        assert "cc_num" not in rows.columns
        assert CARD not in str(rows.collect())
    tokens = [r.card_token for r in dlt.run("cardholder_360").collect()]
    assert len(set(tokens)) == 2 and all(len(t) == 64 for t in tokens)


def test_card_token_is_stable_and_depends_on_the_key(gold):
    def token(key):
        return gold({}, key=key).run("cardholder_360").first().card_token

    assert token(KEY) == token(KEY)
    assert token(KEY) != token("z" * 32)


def test_gold_refuses_to_run_without_a_real_key(gold, load_pipeline):
    with pytest.raises(ValueError):
        gold({}, key="short")
    with pytest.raises(KeyError):
        load_pipeline("gold/aggregate.py")


def test_category_tie_gives_one_row_per_cardholder(gold):
    dlt = gold({}, {"trans_num": "t2", "category": "travel"})
    rows = dlt.run("cardholder_360").collect()
    assert [r.favourite_category for r in rows] == ["shopping_net"]
    assert (rows[0].fraud_count, rows[0].risk_segment) == (2, "Medium Risk")


def test_shared_config_builds_full_table_names():
    from common.config import PipelineConfig

    conf = {"catalog_name": "c", "schema_name": "dev"}
    result = PipelineConfig.from_spark_conf(SimpleNamespace(conf=SimpleNamespace(get=conf.__getitem__)))
    names = result.bronze_table("t"), result.silver_table("t"), result.gold_table("t")
    assert names == ("c.bronze_dev.t", "c.silver_dev.t", "c.gold_dev.t")
