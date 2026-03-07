"""
Bronze Layer – Raw Ingestion Pipeline (Delta Live Tables)

Reads raw credit card transaction CSV files from S3 and writes them as-is
into a Delta managed table inside Unity Catalog.  DLT Expectations act as
the first Data Quality gate: records that violate a constraint are quarantined
into a dead-letter table rather than silently dropped.

Source: credit_card_transactions.csv (1.3M rows, 24 columns)
  Key fields: trans_num (PK), cc_num (cardholder PII), amt, is_fraud flag,
              trans_date_trans_time, merchant, category, state
"""
import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------
# Runtime configuration (injected via DLT pipeline settings)
# ---------------------------------------------------------------------------
S3_SOURCE_PATH = spark.conf.get(
    "s3_source_path",
    "s3://lakehouse-bronze/raw/credit_card_transactions/",
)

# Explicit schema prevents schema inference costs and enforces a contract.
# Column order mirrors the CSV header exactly so positional mapping is unambiguous.
RAW_SCHEMA = StructType(
    [
        StructField("Unnamed: 0",            StringType(),  True),   # pandas row index – dropped downstream
        StructField("trans_date_trans_time", StringType(),  True),
        StructField("cc_num",               StringType(),  True),   # cardholder PK (PII)
        StructField("merchant",             StringType(),  True),
        StructField("category",             StringType(),  True),
        StructField("amt",                  DoubleType(),  True),
        StructField("first",               StringType(),  True),   # PII
        StructField("last",                StringType(),  True),   # PII
        StructField("gender",              StringType(),  True),
        StructField("street",              StringType(),  True),   # PII
        StructField("city",               StringType(),  True),
        StructField("state",              StringType(),  True),
        StructField("zip",                StringType(),  True),    # PII
        StructField("lat",                DoubleType(),  True),
        StructField("long",               DoubleType(),  True),
        StructField("city_pop",           LongType(),    True),
        StructField("job",                StringType(),  True),
        StructField("dob",                StringType(),  True),    # PII
        StructField("trans_num",          StringType(),  True),   # transaction PK
        StructField("unix_time",          LongType(),    True),
        StructField("merch_lat",          DoubleType(),  True),
        StructField("merch_long",         DoubleType(),  True),
        StructField("is_fraud",           IntegerType(), True),
        StructField("merch_zipcode",      StringType(),  True),
    ]
)

_VALID_CATEGORIES = (
    "'entertainment','food_dining','gas_transport','grocery_net','grocery_pos',"
    "'health_fitness','home','kids_pets','misc_net','misc_pos','personal_care',"
    "'shopping_net','shopping_pos','travel'"
)


# ---------------------------------------------------------------------------
# Step 1 – Raw source table (append-only, no expectations)
# ---------------------------------------------------------------------------
@dlt.table(
    name="raw_transactions",
    comment="Raw credit card transactions ingested directly from S3 – no transformations applied.",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def raw_transactions():
    return (
        spark.read.format("csv")
        .schema(RAW_SCHEMA)
        .option("header", "true")
        .option("multiline", "false")
        .option("mode", "PERMISSIVE")
        .option("badRecordsPath", f"{S3_SOURCE_PATH}/_bad_records/")
        .load(S3_SOURCE_PATH)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("year", F.year(F.current_date()))
        .withColumn("month", F.month(F.current_date()))
        # Drop the pandas row-index column (no analytical value)
        .drop("Unnamed: 0")
    )


# ---------------------------------------------------------------------------
# Step 2 – Validated Bronze table (DLT Expectations = Data Quality circuit breakers)
# ---------------------------------------------------------------------------
@dlt.table(
    name="bronze_transactions",
    comment="Validated credit card transactions with data quality rules enforced. "
    "Violations are tracked in the DLT event log.",
    partition_cols=["year", "month"],
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
@dlt.expect_or_drop("valid_trans_num", "trans_num IS NOT NULL")
@dlt.expect_or_drop("valid_cc_num",    "cc_num IS NOT NULL")
@dlt.expect("non_negative_amount",     "amt >= 0")
@dlt.expect("valid_is_fraud",          "is_fraud IN (0, 1)")
@dlt.expect("valid_gender",            "gender IN ('M', 'F')")
@dlt.expect("valid_category",          f"category IN ({_VALID_CATEGORIES})")
def bronze_transactions():
    return (
        dlt.read("raw_transactions")
        .withColumn(
            "amt",
            F.when(F.col("amt").isNull(), F.lit(0.0)).otherwise(F.col("amt")),
        )
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("state",    F.upper(F.trim(F.col("state"))))
        .withColumn("gender",   F.upper(F.trim(F.col("gender"))))
        .withColumn("_bronze_ts", F.current_timestamp())
    )


# ---------------------------------------------------------------------------
# Step 3 – Dead-letter / quarantine table for records failing hard constraints
# ---------------------------------------------------------------------------
@dlt.table(
    name="bronze_transactions_quarantine",
    comment="Records with missing primary keys (trans_num or cc_num) quarantined "
    "for manual review or reprocessing.",
    table_properties={"quality": "quarantine"},
)
def bronze_transactions_quarantine():
    return (
        dlt.read("raw_transactions")
        .where("trans_num IS NULL OR cc_num IS NULL")
        .withColumn("_quarantine_reason", F.lit("missing_primary_key"))
        .withColumn("_quarantine_ts", F.current_timestamp())
    )
