"""
Unit tests for Silver layer – credit card transaction transformation logic.

Run with: pytest tests/unit/test_silver.py -v
"""
import math

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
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
        .appName("aws-silver-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


@pytest.fixture
def bronze_schema():
    """Schema of bronze_transactions after Bronze DLT normalisation."""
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
            StructField("city",               StringType(),  True),
            StructField("state",              StringType(),  True),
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
def bronze_data(spark, bronze_schema):
    """Sample rows covering multiple dates, genders, fraud labels, and geodistances."""
    data = [
        # (trans_date_trans_time, cc_num, merchant, category, amt, first, last, gender,
        #  city, state, lat, long, city_pop, job, dob, trans_num, unix_time,
        #  merch_lat, merch_long, is_fraud, merch_zipcode)
        (
            "2019-01-01 00:00:18", "2703186189652095",
            "fraud_Rippin, Kub and Mann", "misc_net",
            4.97, "Jennifer", "Banks", "F",
            "Moravian Falls", "NC", 36.0788, -81.1781, 3495,
            "Psychologist, counselling", "1988-03-09",
            "0b242abb623afc578575680df30655b9", 1325376018,
            36.011293, -82.048315, 0, "28705",
        ),
        (
            "2019-01-15 14:20:00", "4532797154462835",
            "Kohler-Ward", "grocery_pos",
            85.50, "Michael", "Johnson", "M",
            "New York", "NY", 40.7128, -74.0060, 8336817,
            "Software Engineer", "1985-07-12",
            "aaaa1111bbbb2222cccc3333dddd4444", 1325500000,
            40.730610, -73.935242, 1, None,
        ),
        (
            "2019-02-03 09:15:00", "38859492057661",
            "fraud_Lind-Buckridge", "entertainment",
            620.0, "Susan", "Clark", "F",
            "Los Angeles", "CA", 34.0522, -118.2437, 3979576,
            "Actress", "1975-04-25",
            "eeee5555ffff6666aaaa7777bbbb8888", 1325600000,
            34.0195, -118.4912, 0, "90210",
        ),
        (
            "2019-02-03 10:00:00", "2703186189652095",
            "Merch-Repeat", "gas_transport",
            35.0, "Jennifer", "Banks", "F",
            "Moravian Falls", "NC", 36.0788, -81.1781, 3495,
            "Psychologist, counselling", "1988-03-09",
            "cccccccccccccccccccccccccccccccc", 1325605000,
            36.1, -81.2, 0, "28654",
        ),
    ]
    return spark.createDataFrame(data, schema=bronze_schema)


def apply_silver_transforms(df):
    """Replicates the Silver transformation logic for unit testing."""
    _dlat = (F.col("merch_lat") - F.col("lat")) * F.lit(math.pi / 360)
    _dlon = (F.col("merch_long") - F.col("long")) * F.lit(math.pi / 360)
    _a = (
        F.pow(F.sin(_dlat), 2)
        + F.cos(F.col("lat") * F.lit(math.pi / 180))
        * F.cos(F.col("merch_lat") * F.lit(math.pi / 180))
        * F.pow(F.sin(_dlon), 2)
    )
    _distance_km = F.round(F.lit(2 * 6371) * F.asin(F.sqrt(_a)), 2)

    return (
        df
        .withColumn(
            "transaction_ts",
            F.to_timestamp("trans_date_trans_time", "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn("transaction_date",  F.to_date("transaction_ts"))
        .withColumn("transaction_hour",  F.hour("transaction_ts"))
        .withColumn("day_of_week",       F.dayofweek("transaction_ts"))
        .withColumn(
            "age_years",
            F.floor(
                F.datediff(F.col("transaction_ts"), F.to_date(F.col("dob"), "yyyy-MM-dd"))
                / F.lit(365.25)
            ).cast("int"),
        )
        .withColumn("cardholder_name", F.concat_ws(" ", F.col("first"), F.col("last")))
        .withColumn("is_fraud_flag", F.col("is_fraud").cast(BooleanType()))
        .withColumn("amount_usd", F.col("amt"))
        .withColumn(
            "is_high_value",
            F.when(F.col("amt") >= 500, True).otherwise(False),
        )
        .withColumn("distance_km", _distance_km)
        .withColumn("category", F.lower(F.trim("category")))
        .withColumn("state",    F.upper(F.trim("state")))
        .withColumn("gender",   F.upper(F.trim("gender")))
    )


class TestSilverTransformations:
    def test_timestamp_parsed_correctly(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        assert result.where("transaction_ts IS NULL").count() == 0

    def test_transaction_date_derived(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        dates = {r.transaction_date.strftime("%Y-%m-%d") for r in result.select("transaction_date").collect()}
        assert "2019-01-01" in dates
        assert "2019-02-03" in dates

    def test_transaction_hour_derived(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        hours = {r.transaction_hour for r in result.select("transaction_hour").collect()}
        assert 0 in hours   # 00:00:18
        assert 14 in hours  # 14:20:00

    def test_age_years_positive(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        for r in result.select("age_years").collect():
            assert r.age_years is not None
            assert r.age_years > 0

    def test_cardholder_name_concatenated(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        names = {r.cardholder_name for r in result.select("cardholder_name").collect()}
        assert "Jennifer Banks" in names
        assert "Michael Johnson" in names

    def test_is_fraud_flag_cast_to_boolean(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        # row with is_fraud=1 should have is_fraud_flag=True
        fraud_row = result.where("is_fraud = 1").select("is_fraud_flag").first()
        assert fraud_row.is_fraud_flag is True

    def test_amount_usd_equals_amt(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        for r in result.select("amt", "amount_usd").collect():
            assert abs(r.amt - r.amount_usd) < 0.001

    def test_high_value_flag_above_500(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        # amt=620.0 should be flagged as high value
        hv_row = result.where("amt = 620.0").select("is_high_value").first()
        assert hv_row.is_high_value is True

    def test_high_value_flag_below_500(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        # amt=4.97 should NOT be flagged as high value
        low_row = result.where("amt = 4.97").select("is_high_value").first()
        assert low_row.is_high_value is False

    def test_distance_km_positive(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        for r in result.select("distance_km").collect():
            assert r.distance_km is not None
            assert r.distance_km >= 0

    def test_state_uppercased(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        for r in result.select("state").collect():
            assert r.state == r.state.upper()

    def test_category_lowercased(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        for r in result.select("category").collect():
            assert r.category == r.category.lower()

    def test_record_count_preserved(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        assert result.count() == bronze_data.count()

    def test_same_cc_num_different_trans_nums(self, bronze_data):
        result = apply_silver_transforms(bronze_data)
        cc_count = result.where("cc_num = '2703186189652095'").count()
        assert cc_count == 2  # Jennifer appears twice with different trans_nums
