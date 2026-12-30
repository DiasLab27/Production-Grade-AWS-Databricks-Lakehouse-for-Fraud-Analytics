"""
Silver Layer – Cleansing & Transformation Pipeline (Delta Live Tables)

Reads from the Bronze validated table and applies:
  1. Timestamp parsing from 'trans_date_trans_time' (yyyy-MM-dd HH:mm:ss)
  2. Age derivation from date-of-birth (age_years)
  3. PII consolidation – cardholder_name from first + last; raw name fields dropped
  4. Fraud flag cast to BooleanType
  5. Haversine distance (km) between cardholder and merchant coordinates
  6. SCD Type 1 deduplication via APPLY CHANGES keyed on trans_num
  7. Additional DLT Expectations for business-rule validation
"""
import math

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DateType

# ---------------------------------------------------------------------------
# Runtime configuration
# ---------------------------------------------------------------------------
CATALOG      = spark.conf.get("catalog_name",  "lakehouse_catalog")
BRONZE_SCHEMA = spark.conf.get("bronze_schema", "bronze_main")


# ---------------------------------------------------------------------------
# Step 1 – Read Bronze (streaming view for CDC support)
# ---------------------------------------------------------------------------
@dlt.view(
    name="bronze_transactions_view",
    comment="Streaming view over the Bronze table for incremental processing.",
)
def bronze_transactions_view():
    # An erasure deletes rows in Bronze. Without this option, the next run would fail.
    return spark.readStream.option("skipChangeCommits", "true").table(
        f"{CATALOG}.{BRONZE_SCHEMA}.bronze_transactions"
    )


# ---------------------------------------------------------------------------
# Step 2 – Enrichment view (all transforms applied before SCD merge)
# ---------------------------------------------------------------------------
@dlt.view(
    name="silver_transactions_enriched_view",
    comment="Pre-enrichment view that applies type casts and derived columns before SCD merge.",
)
@dlt.expect_or_drop("valid_trans_num", "trans_num IS NOT NULL")
@dlt.expect_or_drop("positive_amount", "amt > 0")
def silver_transactions_enriched_view():
    # Haversine great-circle distance (cardholder ↔ merchant) in km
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
        dlt.read_stream("bronze_transactions_view")
        # -- Timestamp parsing -------------------------------------------------
        .withColumn(
            "transaction_ts",
            F.to_timestamp(F.col("trans_date_trans_time"), "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn("transaction_date",  F.to_date(F.col("transaction_ts")).cast(DateType()))
        .withColumn("transaction_hour",  F.hour(F.col("transaction_ts")))
        .withColumn("day_of_week",       F.dayofweek(F.col("transaction_ts")))
        # -- Age from date-of-birth -------------------------------------------
        .withColumn(
            "age_years",
            F.floor(
                F.datediff(F.col("transaction_ts"), F.to_date(F.col("dob"), "yyyy-MM-dd"))
                / F.lit(365.25)
            ).cast("int"),
        )
        # -- PII consolidation ------------------------------------------------
        .withColumn("cardholder_name", F.concat_ws(" ", F.col("first"), F.col("last")))
        # -- Fraud flag -------------------------------------------------------
        .withColumn("is_fraud_flag", F.col("is_fraud").cast(BooleanType()))
        # -- Amount (all USD, no FX conversion needed) ------------------------
        .withColumn("amount_usd", F.col("amt"))
        .withColumn(
            "is_high_value",
            F.when(F.col("amt") >= 500, F.lit(True)).otherwise(F.lit(False)),
        )
        # -- Geo distance -----------------------------------------------------
        .withColumn("distance_km", _distance_km)
        # -- Normalisation ----------------------------------------------------
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("state",    F.upper(F.trim(F.col("state"))))
        .withColumn("gender",   F.upper(F.trim(F.col("gender"))))
        # -- Audit ------------------------------------------------------------
        .withColumn("_silver_ts", F.current_timestamp())
        # -- Drop raw PII fields and staging columns -------------------------
        .drop(
            "first", "last", "street", "zip", "dob",   # PII dropped; kept as cardholder_name / age_years
            "trans_date_trans_time",                    # replaced by transaction_ts
            "_source_file", "_ingest_ts", "year", "month",
        )
    )


# ---------------------------------------------------------------------------
# Step 3 – SCD Type 1 merge via APPLY CHANGES (keeps latest record per trans_num)
# ---------------------------------------------------------------------------
dlt.create_streaming_table(
    name="silver_transactions",
    comment="Deduplicated, cleansed, and enriched credit card transactions – Silver layer.",
    partition_cols=["transaction_date"],
    table_properties={
        "quality": "silver",
        # Lowest and highest values are kept in the table log: no personal data in this list.
        "delta.dataSkippingStatsColumns": "trans_num,transaction_ts,amount_usd,category,state",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
    expect_all={
        "valid_amount":           "amt >= 0",
        "valid_transaction_date": "transaction_date IS NOT NULL",
        "valid_cc_num":           "cc_num IS NOT NULL",
        "valid_fraud_flag":       "is_fraud IN (0, 1)",
    },
)

dlt.apply_changes(
    target="silver_transactions",
    source="silver_transactions_enriched_view",
    keys=["trans_num"],
    # The most recent file wins. The transaction time cannot order a correction,
    # because a correction usually keeps the same transaction time.
    sequence_by=F.struct("_source_file_ts", "transaction_ts"),
    stored_as_scd_type=1,
    column_list=[
        "trans_num",
        "cc_num",
        "merchant",
        "category",
        "amt",
        "amount_usd",
        "is_fraud",
        "is_fraud_flag",
        "gender",
        "city",
        "state",
        "lat",
        "long",
        "city_pop",
        "job",
        "unix_time",
        "merch_lat",
        "merch_long",
        "merch_zipcode",
        "transaction_ts",
        "transaction_date",
        "transaction_hour",
        "day_of_week",
        "age_years",
        "cardholder_name",
        "is_high_value",
        "distance_km",
        "_bronze_ts",
        "_silver_ts",
    ],
)
