"""
Gold Layer – Business Aggregation Pipeline (Delta Live Tables)

Reads from the Silver table and produces three Gold-level summary tables:
  1. daily_fraud_summary    – per-day KPIs: volume, revenue, fraud rate by category/state
  2. cardholder_360         – per-cardholder lifetime value, fraud rate, and risk segment
  3. merchant_performance   – per-merchant revenue, fraud volume, and avg ticket

All Gold tables are batch (non-continuous) for cost efficiency and to allow
safe full recompute when Silver data is corrected via SCD Type 1.
"""
import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# Runtime configuration
# ---------------------------------------------------------------------------
CATALOG       = spark.conf.get("catalog_name",  "lakehouse_catalog")
SILVER_SCHEMA = spark.conf.get("silver_schema", "silver_main")

# Secret key of the card token, read from a secret scope (see gold_pipeline.yml).
# No default: without a key, a hashed card number can be guessed by trying all numbers.
CARD_TOKEN_KEY = spark.conf.get("card_token_key")
if len(CARD_TOKEN_KEY) < 32:
    raise ValueError("card_token_key must have at least 32 characters")


def card_token(card_number):
    """Stable identifier of a card. Same card, same token; no way back without the key."""
    return F.sha2(F.concat(F.lit(CARD_TOKEN_KEY), F.lit(":"), card_number), 256)


# ---------------------------------------------------------------------------
# Shared source snapshot
# ---------------------------------------------------------------------------
@dlt.view(
    name="silver_transactions_source",
    comment="Batch snapshot of the Silver transactions table for Gold aggregations.",
)
def silver_transactions_source():
    return spark.read.format("delta").table(
        f"{CATALOG}.{SILVER_SCHEMA}.silver_transactions"
    )


# ---------------------------------------------------------------------------
# Gold Table 1 – Daily Fraud Summary
# ---------------------------------------------------------------------------
@dlt.table(
    name="daily_fraud_summary",
    comment="Daily KPIs per category and US state: transaction volume, revenue (USD), "
    "fraud count, and fraud rate percentage.",
    partition_cols=["report_date"],
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
    },
)
@dlt.expect("non_null_report_date",     "report_date IS NOT NULL")
@dlt.expect("non_negative_total_amt",   "total_transaction_volume_usd >= 0")
@dlt.expect("fraud_rate_in_range",      "fraud_rate_pct BETWEEN 0 AND 100")
def daily_fraud_summary():
    silver = dlt.read("silver_transactions_source")
    return (
        silver.groupBy(
            F.col("transaction_date").alias("report_date"),
            "category",
            "state",
        )
        .agg(
            F.count("trans_num").alias("total_transactions"),
            F.sum(F.when(F.col("is_fraud") == 1, 1).otherwise(0)).alias("fraud_transactions"),
            F.sum("amount_usd").alias("total_transaction_volume_usd"),
            F.sum(
                F.when(F.col("is_fraud") == 0, F.col("amount_usd")).otherwise(F.lit(0.0))
            ).alias("legitimate_revenue_usd"),
            F.avg("amount_usd").alias("avg_ticket_usd"),
            F.max("amount_usd").alias("max_transaction_usd"),
            F.countDistinct("cc_num").alias("unique_cardholders"),
            F.countDistinct("merchant").alias("unique_merchants"),
            F.sum(F.when(F.col("is_high_value"), 1).otherwise(0)).alias("high_value_count"),
        )
        .withColumn(
            "fraud_rate_pct",
            F.round(F.col("fraud_transactions") / F.col("total_transactions") * 100, 2),
        )
        .withColumn("_gold_ts", F.current_timestamp())
    )


# ---------------------------------------------------------------------------
# Gold Table 2 – Cardholder 360 (Lifetime Value & Risk Segment)
# ---------------------------------------------------------------------------
@dlt.table(
    name="cardholder_360",
    comment="Per-cardholder lifetime metrics: total spend, fraud rate, favourite "
    "category, and risk segment classification.",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("non_null_card_token", "card_token IS NOT NULL")
def cardholder_360():
    silver = dlt.read("silver_transactions_source")

    base = silver.groupBy("cc_num").agg(
        F.count("trans_num").alias("total_transactions"),
        F.sum("amount_usd").alias("total_spend_usd"),
        F.avg("amount_usd").alias("avg_spend_usd"),
        F.sum(F.when(F.col("is_fraud") == 1, 1).otherwise(0)).alias("fraud_count"),
        F.max("transaction_date").alias("last_transaction_date"),
        F.min("transaction_date").alias("first_transaction_date"),
        F.countDistinct("merchant").alias("unique_merchants_visited"),
        F.avg("distance_km").alias("avg_distance_km"),
        F.first("gender", ignorenulls=True).alias("gender"),
        F.first("state",  ignorenulls=True).alias("home_state"),
    )

    fav_category = (
        silver.groupBy("cc_num", "category")
        .agg(F.count("trans_num").alias("cat_count"))
        .withColumn(
            "rank",
            # row_number, not rank: a tie must not create two rows for one cardholder
            F.row_number().over(
                Window.partitionBy("cc_num").orderBy(F.col("cat_count").desc(), "category")
            ),
        )
        .where("rank = 1")
        .select("cc_num", F.col("category").alias("favourite_category"))
    )

    return (
        base.join(fav_category, on="cc_num", how="left")
        # The card number never reaches Gold.
        .withColumn("card_token", card_token(F.col("cc_num")))
        .drop("cc_num")
        .withColumn(
            "fraud_rate_pct",
            F.round(F.col("fraud_count") / F.col("total_transactions") * 100, 2),
        )
        .withColumn(
            "days_since_last_transaction",
            F.datediff(F.current_date(), F.col("last_transaction_date")),
        )
        .withColumn(
            "risk_segment",
            F.when(F.col("fraud_count") >= 3,          F.lit("High Risk"))
            .when(F.col("fraud_count") >= 1,           F.lit("Medium Risk"))
            .otherwise(F.lit("Low Risk")),
        )
        .withColumn(
            "customer_segment",
            F.when(F.col("total_spend_usd") >= 10_000, F.lit("VIP"))
            .when(F.col("total_spend_usd") >= 2_000,   F.lit("Regular"))
            .otherwise(F.lit("Occasional")),
        )
        .withColumn("report_date", F.current_date())
        .withColumn("_gold_ts",    F.current_timestamp())
    )


# ---------------------------------------------------------------------------
# Gold Table 3 – Merchant Performance
# ---------------------------------------------------------------------------
@dlt.table(
    name="merchant_performance",
    comment="Per-merchant revenue analytics, fraud volume, and avg ticket (amounts in USD).",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
    },
)
@dlt.expect("non_null_merchant", "merchant IS NOT NULL")
def merchant_performance():
    silver = dlt.read("silver_transactions_source")

    return (
        silver.groupBy("merchant", "category")
        .agg(
            F.count("trans_num").alias("total_transactions"),
            F.sum("amount_usd").alias("gross_revenue_usd"),
            F.sum(
                F.when(F.col("is_fraud") == 1, F.col("amount_usd")).otherwise(F.lit(0.0))
            ).alias("fraudulent_volume_usd"),
            F.countDistinct("cc_num").alias("unique_customers"),
            F.avg("amount_usd").alias("avg_transaction_usd"),
            F.max("amount_usd").alias("max_transaction_usd"),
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
        .withColumn("report_date", F.current_date())
        .withColumn("_gold_ts",    F.current_timestamp())
    )
