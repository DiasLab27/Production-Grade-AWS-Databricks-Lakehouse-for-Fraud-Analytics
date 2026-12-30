"""
Bronze Layer – Raw Ingestion Pipeline (Delta Live Tables)

Uses Databricks Auto Loader (cloudFiles) to load only the new credit card
transaction CSV files from S3 into streaming tables in Unity Catalog.  The
tables are append-only, so the Silver pipeline can follow them as a stream.
Records that break a blocking rule go to a quarantine table with the reason.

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

# Delta keeps the lowest and highest values of these columns in the table log.
# No personal data here, otherwise it would stay in the log after an erasure.
STATS_COLUMNS = "trans_num,amt,category,state,_ingest_ts"


# Blocking rules: a row that breaks one of them goes to quarantine, with the rule names.
# Each expression must be true or false, never NULL.
BLOCKING_RULES = {
    "valid_trans_num": "trans_num IS NOT NULL",
    "valid_cc_num":    "cc_num IS NOT NULL",
    "positive_amount": "amt IS NOT NULL AND amt > 0",
    "valid_timestamp": "try_to_timestamp(trans_date_trans_time, 'yyyy-MM-dd HH:mm:ss') IS NOT NULL",
}

# Warning rules: the row continues, the violation is counted in the event log.
WARNING_RULES = {
    "valid_is_fraud": "is_fraud IN (0, 1)",
    "valid_gender":   "gender IN ('M', 'F')",
    "valid_category": f"category IN ({_VALID_CATEGORIES})",
}


# ---------------------------------------------------------------------------
# Step 1 – Auto Loader streaming source (raw, no expectations)
# ---------------------------------------------------------------------------
@dlt.table(
    name="raw_transactions",
    comment="Raw credit card transactions ingested from S3 via Auto Loader – no transformations applied.",
    table_properties={
        "quality": "bronze",
        "delta.dataSkippingStatsColumns": STATS_COLUMNS,
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def raw_transactions():
    return (
        spark.readStream.format("cloudFiles")
        # The pipeline manages the schema location and the checkpoint.
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("header", "true")
        .option("multiLine", "false")
        # With an explicit schema, the rescue column must be requested by name.
        .option("rescuedDataColumn", "_rescued_data")
        .schema(RAW_SCHEMA)
        .load(S3_SOURCE_PATH)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        # Used by Silver to decide which version of a transaction is the latest.
        .withColumn("_source_file_ts", F.col("_metadata.file_modification_time"))
        .withColumn("year", F.year(F.current_date()))
        .withColumn("month", F.month(F.current_date()))
        # Drop the pandas row-index column (no analytical value)
        .drop("Unnamed: 0")
    )


def new_raw_rows():
    """Follow the raw table. An erasure deletes rows there, and must not stop the stream."""
    return spark.readStream.option("skipChangeCommits", "true").table("raw_transactions")


# ---------------------------------------------------------------------------
# Step 2 – Validated Bronze table (DLT Expectations = Data Quality gate)
# ---------------------------------------------------------------------------
@dlt.table(
    name="bronze_transactions",
    comment="Validated credit card transactions with data quality rules enforced. "
    "Violations are tracked in the DLT event log.",
    partition_cols=["year", "month"],
    table_properties={
        "quality": "bronze",
        "delta.dataSkippingStatsColumns": STATS_COLUMNS,
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
@dlt.expect_all_or_drop(BLOCKING_RULES)
@dlt.expect_all(WARNING_RULES)
def bronze_transactions():
    return (
        new_raw_rows()
        .withColumn("category", F.lower(F.trim(F.col("category"))))
        .withColumn("state",    F.upper(F.trim(F.col("state"))))
        .withColumn("gender",   F.upper(F.trim(F.col("gender"))))
        .withColumn("_bronze_ts", F.current_timestamp())
    )


# ---------------------------------------------------------------------------
# Step 3 – Quarantine table: every row dropped by step 2, with the reason
# ---------------------------------------------------------------------------
@dlt.table(
    name="bronze_transactions_quarantine",
    comment="Records that break at least one blocking rule, stored with the rule names "
    "for manual review or reprocessing.",
    table_properties={"quality": "quarantine", "delta.dataSkippingStatsColumns": STATS_COLUMNS},
)
def bronze_transactions_quarantine():
    broken_rules = [
        F.when(~F.expr(rule), F.lit(name)) for name, rule in BLOCKING_RULES.items()
    ]
    return (
        new_raw_rows()
        .withColumn("_quarantine_reason", F.concat_ws(", ", *broken_rules))
        .where("_quarantine_reason <> ''")
        .withColumn("_quarantine_ts", F.current_timestamp())
    )
