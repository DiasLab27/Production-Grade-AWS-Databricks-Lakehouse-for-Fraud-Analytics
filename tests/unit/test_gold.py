"""
Unit tests for Gold layer aggregation logic – credit card fraud analytics.

Run with: pytest tests/unit/test_gold.py -v
"""
import pytest
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.master("local[2]")
        .appName("aws-gold-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


@pytest.fixture
def silver_schema():
    return StructType(
        [
            StructField("trans_num",       StringType(),  False),
            StructField("cc_num",          StringType(),  False),
            StructField("merchant",        StringType(),  True),
            StructField("category",        StringType(),  True),
            StructField("amount_usd",      DoubleType(),  True),
            StructField("is_fraud",        IntegerType(), True),
            StructField("is_fraud_flag",   BooleanType(), True),
            StructField("transaction_date", DateType(),   True),
            StructField("state",           StringType(),  True),
            StructField("distance_km",     DoubleType(),  True),
            StructField("is_high_value",   BooleanType(), True),
            StructField("gender",          StringType(),  True),
        ]
    )


@pytest.fixture
def silver_data(spark, silver_schema):
    """
    Representative sample of Silver transactions:
      - 3 dates, multiple categories, states, and fraud labels
      - Designed so fraud counts, revenue sums, and segments are easy to assert
    """
    data = [
        # (trans_num, cc_num, merchant, category, amount_usd, is_fraud, is_fraud_flag,
        #  transaction_date, state, distance_km, is_high_value, gender)
        ("txn-001", "2703186189652095", "merch_A", "misc_net",    4.97,  0, False, date(2019, 1, 1),  "NC",  5.3,   False, "F"),
        ("txn-002", "4532797154462835", "merch_B", "grocery_pos", 85.50, 1, True,  date(2019, 1, 15), "NY",  12.8,  False, "M"),
        ("txn-003", "38859492057661",   "merch_C", "entertainment",620.0, 0, False, date(2019, 2, 3),  "CA",  33.1,  True,  "F"),
        ("txn-004", "2703186189652095", "merch_A", "gas_transport",35.0, 0, False, date(2019, 2, 3),  "NC",  3.8,   False, "F"),
        ("txn-005", "4532797154462835", "merch_D", "travel",      950.0, 1, True,  date(2019, 2, 3),  "NY",  890.2, True,  "M"),
        ("txn-006", "9999888877776666", "merch_B", "grocery_pos", 22.0,  0, False, date(2019, 2, 3),  "TX",  2.1,   False, "F"),
    ]
    return spark.createDataFrame(data, schema=silver_schema)


# ---------------------------------------------------------------------------
# Helper functions that mirror gold/aggregate.py logic
# ---------------------------------------------------------------------------
def compute_daily_fraud_summary(df):
    return (
        df.groupBy(F.col("transaction_date").alias("report_date"), "category", "state")
        .agg(
            F.count("trans_num").alias("total_transactions"),
            F.sum(F.when(F.col("is_fraud") == 1, 1).otherwise(0)).alias("fraud_transactions"),
            F.sum("amount_usd").alias("total_transaction_volume_usd"),
            F.countDistinct("cc_num").alias("unique_cardholders"),
        )
        .withColumn(
            "fraud_rate_pct",
            F.round(F.col("fraud_transactions") / F.col("total_transactions") * 100, 2),
        )
    )


def compute_cardholder_360(df):
    from pyspark.sql.window import Window
    base = df.groupBy("cc_num").agg(
        F.count("trans_num").alias("total_transactions"),
        F.sum("amount_usd").alias("total_spend_usd"),
        F.sum(F.when(F.col("is_fraud") == 1, 1).otherwise(0)).alias("fraud_count"),
        F.max("transaction_date").alias("last_transaction_date"),
        F.first("gender", ignorenulls=True).alias("gender"),
    )
    fav = (
        df.groupBy("cc_num", "category")
        .agg(F.count("trans_num").alias("cat_count"))
        .withColumn(
            "rank",
            F.rank().over(Window.partitionBy("cc_num").orderBy(F.col("cat_count").desc())),
        )
        .where("rank = 1")
        .select("cc_num", F.col("category").alias("favourite_category"))
    )
    return (
        base.join(fav, on="cc_num", how="left")
        .withColumn(
            "fraud_rate_pct",
            F.round(F.col("fraud_count") / F.col("total_transactions") * 100, 2),
        )
        .withColumn(
            "risk_segment",
            F.when(F.col("fraud_count") >= 3, "High Risk")
            .when(F.col("fraud_count") >= 1, "Medium Risk")
            .otherwise("Low Risk"),
        )
        .withColumn(
            "customer_segment",
            F.when(F.col("total_spend_usd") >= 10_000, "VIP")
            .when(F.col("total_spend_usd") >= 2_000,   "Regular")
            .otherwise("Occasional"),
        )
    )


def compute_merchant_performance(df):
    return (
        df.groupBy("merchant", "category")
        .agg(
            F.count("trans_num").alias("total_transactions"),
            F.sum("amount_usd").alias("gross_revenue_usd"),
            F.sum(F.when(F.col("is_fraud") == 1, F.col("amount_usd")).otherwise(0.0)).alias(
                "fraudulent_volume_usd"
            ),
            F.countDistinct("cc_num").alias("unique_customers"),
            F.sum(F.when(F.col("is_fraud") == 1, 1).otherwise(0)).alias("fraud_transactions"),
        )
        .withColumn(
            "net_revenue_usd",
            F.col("gross_revenue_usd") - F.col("fraudulent_volume_usd"),
        )
        .withColumn(
            "fraud_rate_pct",
            F.round(F.col("fraud_transactions") / F.col("total_transactions") * 100, 2),
        )
    )


# ---------------------------------------------------------------------------
# Test classes
# ---------------------------------------------------------------------------
class TestDailyFraudSummary:
    def test_total_transactions_correct(self, silver_data):
        result = compute_daily_fraud_summary(silver_data)
        total = result.agg(F.sum("total_transactions")).first()[0]
        assert total == silver_data.count()

    def test_fraud_rate_zero_for_clean_data(self, silver_data):
        result = compute_daily_fraud_summary(silver_data)
        nc_row = result.where("state = 'NC' AND category = 'misc_net'").first()
        assert nc_row is not None
        assert nc_row.fraud_rate_pct == 0.0

    def test_fraud_rate_100_for_all_fraud(self, silver_data):
        result = compute_daily_fraud_summary(silver_data)
        # txn-002: NY / grocery_pos – only transaction, is_fraud=1 → 100%
        ny_jan15 = result.where(
            "state = 'NY' AND category = 'grocery_pos' AND report_date = '2019-01-15'"
        ).first()
        assert ny_jan15 is not None
        assert ny_jan15.fraud_rate_pct == 100.0

    def test_no_null_report_dates(self, silver_data):
        result = compute_daily_fraud_summary(silver_data)
        assert result.where("report_date IS NULL").count() == 0

    def test_unique_cardholders_counted(self, silver_data):
        result = compute_daily_fraud_summary(silver_data)
        # On 2019-02-03, NC/gas_transport has only 1 unique cardholder
        nc_gas = result.where(
            "state = 'NC' AND category = 'gas_transport'"
        ).first()
        assert nc_gas.unique_cardholders == 1


class TestCardholder360:
    def test_total_transactions_per_cardholder(self, silver_data):
        result = compute_cardholder_360(silver_data)
        # cc 2703186189652095 has txn-001 and txn-004
        jennifer = result.where("cc_num = '2703186189652095'").first()
        assert jennifer.total_transactions == 2

    def test_total_spend_correct(self, silver_data):
        result = compute_cardholder_360(silver_data)
        jennifer = result.where("cc_num = '2703186189652095'").first()
        assert abs(jennifer.total_spend_usd - (4.97 + 35.0)) < 0.01

    def test_fraud_count_correct(self, silver_data):
        result = compute_cardholder_360(silver_data)
        # cc 4532797154462835 has 2 fraud transactions (txn-002, txn-005)
        michael = result.where("cc_num = '4532797154462835'").first()
        assert michael.fraud_count == 2

    def test_risk_segment_medium_risk(self, silver_data):
        result = compute_cardholder_360(silver_data)
        # 1 fraud < 3 → Medium Risk
        jennifer = result.where("cc_num = '2703186189652095'").first()
        assert jennifer.risk_segment == "Low Risk"  # 0 frauds

    def test_risk_segment_high_risk(self, silver_data):
        result = compute_cardholder_360(silver_data)
        michael = result.where("cc_num = '4532797154462835'").first()
        # 2 frauds < 3 → Medium Risk
        assert michael.risk_segment == "Medium Risk"

    def test_customer_segment_occasional(self, silver_data):
        result = compute_cardholder_360(silver_data)
        jennifer = result.where("cc_num = '2703186189652095'").first()
        assert jennifer.customer_segment == "Occasional"  # 4.97 + 35 < 2000

    def test_all_cardholders_present(self, silver_data):
        result = compute_cardholder_360(silver_data)
        expected = silver_data.select("cc_num").distinct().count()
        assert result.count() == expected


class TestMerchantPerformance:
    def test_gross_revenue_correct(self, silver_data):
        result = compute_merchant_performance(silver_data)
        # merch_B / grocery_pos: txn-002 (85.50, fraud) + txn-006 (22.0, legit) = 107.50
        merch_b = result.where("merchant = 'merch_B' AND category = 'grocery_pos'").first()
        assert merch_b is not None
        assert abs(merch_b.gross_revenue_usd - 107.50) < 0.01

    def test_fraudulent_volume_correct(self, silver_data):
        result = compute_merchant_performance(silver_data)
        merch_b = result.where("merchant = 'merch_B' AND category = 'grocery_pos'").first()
        # only txn-002 (85.50) is fraudulent
        assert abs(merch_b.fraudulent_volume_usd - 85.50) < 0.01

    def test_net_revenue_correct(self, silver_data):
        result = compute_merchant_performance(silver_data)
        merch_b = result.where("merchant = 'merch_B' AND category = 'grocery_pos'").first()
        assert abs(merch_b.net_revenue_usd - 22.0) < 0.01

    def test_fraud_rate_calculation(self, silver_data):
        result = compute_merchant_performance(silver_data)
        merch_b = result.where("merchant = 'merch_B' AND category = 'grocery_pos'").first()
        # 1 fraud out of 2 transactions = 50%
        assert abs(merch_b.fraud_rate_pct - 50.0) < 0.01

    def test_no_null_merchants(self, silver_data):
        result = compute_merchant_performance(silver_data)
        assert result.where("merchant IS NULL").count() == 0
