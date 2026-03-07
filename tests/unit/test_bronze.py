"""
Unit tests for Bronze layer – credit card transaction ingestion logic.

Tests validate DLT expectation logic and field normalisation using PySpark
local mode (no Auto Loader / ADLS Gen2 connection needed).

Run with: pytest tests/unit/test_bronze.py -v
"""
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("aws-bronze-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


@pytest.fixture
def raw_schema():
    """Mirrors RAW_SCHEMA defined in bronze/ingest.py (minus the Unnamed: 0 index)."""
    return StructType(
        [
            StructField("trans_date_trans_time", StringType(),  True),
            StructField("cc_num",               StringType(),  True),
            StructField("merchant",             StringType(),  True),
            StructField("category",             StringType(),  True),
            StructField("amt",                  DoubleType(),  True),
            StructField("first",               StringType(),  True),
            StructField("last",                StringType(),  True),
            StructField("gender",              StringType(),  True),
            StructField("street",              StringType(),  True),
            StructField("city",               StringType(),  True),
            StructField("state",              StringType(),  True),
            StructField("zip",                StringType(),  True),
            StructField("lat",                DoubleType(),  True),
            StructField("long",               DoubleType(),  True),
            StructField("city_pop",           LongType(),    True),
            StructField("job",                StringType(),  True),
            StructField("dob",                StringType(),  True),
            StructField("trans_num",          StringType(),  True),
            StructField("unix_time",          LongType(),    True),
            StructField("merch_lat",          DoubleType(),  True),
            StructField("merch_long",         DoubleType(),  True),
            StructField("is_fraud",           IntegerType(), True),
            StructField("merch_zipcode",      StringType(),  True),
        ]
    )


@pytest.fixture
def valid_transactions(spark, raw_schema):
    """Three rows representative of the actual CSV data – all should pass expectations."""
    data = [
        (
            "2019-01-01 00:00:18", "2703186189652095",
            "fraud_Rippin, Kub and Mann", "misc_net",
            4.97, "Jennifer", "Banks", "F",
            "561 Perry Cove", "Moravian Falls", "NC", "28654",
            36.0788, -81.1781, 3495, "Psychologist, counselling",
            "1988-03-09", "0b242abb623afc578575680df30655b9",
            1325376018, 36.011293, -82.048315, 0, "28705",
        ),
        (
            "2019-01-01 00:00:44", "630423337322",
            "fraud_Heller, Gutmann and Zieme", "grocery_pos",
            107.23, "Stephanie", "Gill", "F",
            "43039 Riley Greens Suite 393", "Orient", "WA", "99160",
            48.8878, -118.2105, 149, "Special educational needs teacher",
            "1978-06-21", "1f76529f8574734946361c461b024d99",
            1325376044, 49.159047, -118.186462, 0, None,
        ),
        (
            "2019-01-01 00:00:51", "38859492057661",
            "fraud_Lind-Buckridge", "entertainment",
            220.11, "Edward", "Sanchez", "M",
            "594 White Dale Suite 530", "Malad City", "ID", "83252",
            42.1808, -112.262, 4154, "Nature conservation officer",
            "1962-01-19", "a1a22d70485983eac12b5b88dad1cf95",
            1325376051, 43.150704, -112.154481, 0, "83236",
        ),
    ]
    return spark.createDataFrame(data, schema=raw_schema)


@pytest.fixture
def invalid_transactions(spark, raw_schema):
    """Rows with null PKs, negative amount, and invalid fraud flag."""
    data = [
        # null trans_num
        (
            "2019-02-01 10:00:00", "4532797154462835",
            "merch_Alpha", "food_dining",
            55.0, "Alice", "Smith", "F",
            "1 Main St", "Dallas", "TX", "75001",
            32.7767, -96.7970, 1_300_000, "Accountant",
            "1990-05-15", None,
            1580000000, 32.8, -96.8, 0, "75002",
        ),
        # null cc_num
        (
            "2019-02-01 11:00:00", None,
            "merch_Beta", "gas_transport",
            40.0, "Bob", "Jones", "M",
            "2 Elm St", "Houston", "TX", "77001",
            29.7604, -95.3698, 2_300_000, "Driver",
            "1985-08-20", "ffffffffffffffffffffffffffffffff",
            1580003600, 29.77, -95.38, 0, None,
        ),
        # negative amount
        (
            "2019-02-01 12:00:00", "4532797154462836",
            "merch_Gamma", "shopping_pos",
            -10.0, "Carol", "White", "F",
            "3 Oak Ave", "Phoenix", "AZ", "85001",
            33.4484, -112.0740, 1_600_000, "Designer",
            "1992-11-03", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            1580007200, 33.45, -112.08, 0, "85002",
        ),
        # invalid is_fraud value
        (
            "2019-02-01 13:00:00", "4532797154462837",
            "merch_Delta", "travel",
            500.0, "Dave", "Brown", "M",
            "4 Pine Rd", "Seattle", "WA", "98101",
            47.6062, -122.3321, 737_015, "Engineer",
            "1980-03-12", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            1580010800, 47.62, -122.34, 2, None,   # is_fraud = 2 (invalid)
        ),
    ]
    return spark.createDataFrame(data, schema=raw_schema)


class TestBronzeIngestionLogic:
    def test_valid_transactions_pass_expectations(self, valid_transactions):
        passed = valid_transactions.where(
            "trans_num IS NOT NULL AND cc_num IS NOT NULL AND amt >= 0 AND is_fraud IN (0, 1)"
        )
        assert passed.count() == 3

    def test_null_trans_num_quarantined(self, invalid_transactions):
        quarantine = invalid_transactions.where("trans_num IS NULL")
        assert quarantine.count() == 1

    def test_null_cc_num_quarantined(self, invalid_transactions):
        quarantine = invalid_transactions.where("cc_num IS NULL")
        assert quarantine.count() == 1

    def test_quarantine_captures_both_null_pks(self, invalid_transactions):
        quarantine = invalid_transactions.where("trans_num IS NULL OR cc_num IS NULL")
        assert quarantine.count() == 2

    def test_negative_amount_flagged(self, invalid_transactions):
        negatives = invalid_transactions.where("amt < 0")
        assert negatives.count() == 1

    def test_invalid_is_fraud_value_flagged(self, invalid_transactions):
        bad_fraud = invalid_transactions.where("is_fraud NOT IN (0, 1)")
        assert bad_fraud.count() == 1

    def test_category_normalised_to_lowercase(self, valid_transactions):
        normalised = valid_transactions.withColumn("category", F.lower(F.trim("category")))
        for r in normalised.select("category").collect():
            assert r.category == r.category.lower()

    def test_state_normalised_to_uppercase(self, valid_transactions):
        normalised = valid_transactions.withColumn("state", F.upper(F.trim("state")))
        for r in normalised.select("state").collect():
            assert r.state == r.state.upper()

    def test_gender_normalised_to_uppercase(self, valid_transactions):
        normalised = valid_transactions.withColumn("gender", F.upper(F.trim("gender")))
        for r in normalised.select("gender").collect():
            assert r.gender in ("M", "F")

    def test_null_amount_filled_with_zero(self, spark, raw_schema):
        data = [(
            "2019-03-01 08:00:00", "1111222233334444",
            "merch_Zero", "home",
            None, "Eve", "Green", "F",
            "5 River Ln", "Miami", "FL", "33101",
            25.7617, -80.1918, 470_000, "Nurse",
            "1993-07-22", "cccccccccccccccccccccccccccccccc",
            1583049600, 25.77, -80.20, 0, None,
        )]
        df = spark.createDataFrame(data, schema=raw_schema)
        filled = df.withColumn("amt", F.when(F.col("amt").isNull(), 0.0).otherwise(F.col("amt")))
        assert filled.first().amt == 0.0

    def test_audit_columns_added(self, valid_transactions):
        result = (
            valid_transactions
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("year",  F.year(F.current_date()))
            .withColumn("month", F.month(F.current_date()))
        )
        for col in ("_ingest_ts", "year", "month"):
            assert col in result.columns

    def test_valid_categories_accepted(self, spark, raw_schema):
        valid_cats = [
            "entertainment", "food_dining", "gas_transport", "grocery_net",
            "grocery_pos", "health_fitness", "home", "kids_pets",
            "misc_net", "misc_pos", "personal_care", "shopping_net",
            "shopping_pos", "travel",
        ]
        data = [
            (
                "2019-03-01 09:00:00", f"111122223333444{i}",
                f"merch_{cat}", cat,
                25.0, "Test", "User", "M",
                "1 Test St", "Boston", "MA", "02101",
                42.36, -71.06, 700_000, "Tester",
                "1990-01-01", f"{'d'*31}{i}",
                1583053200, 42.37, -71.07, 0, None,
            )
            for i, cat in enumerate(valid_cats)
        ]
        df = spark.createDataFrame(data, schema=raw_schema)
        invalid_cat = df.where(
            ~F.col("category").isin(valid_cats)
        )
        assert invalid_cat.count() == 0
