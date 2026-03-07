"""
Shared configuration and utilities for the Lakehouse DLT pipelines.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, Optional


@dataclass
class PipelineConfig:
    """Runtime configuration resolved from DLT pipeline settings."""

    catalog_name: str
    s3_source_path: str
    bronze_schema: str
    silver_schema: str
    gold_schema: str
    pipeline_layer: str
    checkpoint_base_path: Optional[str] = None
    extra: Dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_spark_conf(cls, spark) -> "PipelineConfig":
        """Resolve config values from Spark / DLT runtime conf."""
        conf = spark.conf

        def get(key: str, default: str = "") -> str:
            try:
                return conf.get(key)
            except Exception:
                return os.environ.get(key, default)

        catalog_name = get("catalog_name", "lakehouse_catalog")
        schema_prefix = get("schema_name", "main")

        return cls(
            catalog_name=catalog_name,
            s3_source_path=get(
                "s3_source_path",
                "s3://lakehouse-bronze/raw/credit_card_transactions/",
            ),
            bronze_schema=get("bronze_schema", f"bronze_{schema_prefix}"),
            silver_schema=get("silver_schema", f"silver_{schema_prefix}"),
            gold_schema=get("gold_schema", f"gold_{schema_prefix}"),
            pipeline_layer=get("pipeline_layer", "bronze"),
        )

    def bronze_table(self, table: str) -> str:
        return f"{self.catalog_name}.{self.bronze_schema}.{table}"

    def silver_table(self, table: str) -> str:
        return f"{self.catalog_name}.{self.silver_schema}.{table}"

    def gold_table(self, table: str) -> str:
        return f"{self.catalog_name}.{self.gold_schema}.{table}"


# ---------------------------------------------------------------------------
# Shared column constants
# ---------------------------------------------------------------------------

# DDL string used for documentation / SQL scripts; the actual StructType lives
# in the pipeline files to keep imports self-contained.
RAW_CSV_SCHEMA = """
    `Unnamed: 0`          STRING,
    trans_date_trans_time STRING,
    cc_num                STRING,
    merchant              STRING,
    category              STRING,
    amt                   DOUBLE,
    first                 STRING,
    last                  STRING,
    gender                STRING,
    street                STRING,
    city                  STRING,
    state                 STRING,
    zip                   STRING,
    lat                   DOUBLE,
    long                  DOUBLE,
    city_pop              LONG,
    job                   STRING,
    dob                   STRING,
    trans_num             STRING,
    unix_time             LONG,
    merch_lat             DOUBLE,
    merch_long            DOUBLE,
    is_fraud              INT,
    merch_zipcode         STRING
"""

VALID_CATEGORIES = (
    "entertainment",
    "food_dining",
    "gas_transport",
    "grocery_net",
    "grocery_pos",
    "health_fitness",
    "home",
    "kids_pets",
    "misc_net",
    "misc_pos",
    "personal_care",
    "shopping_net",
    "shopping_pos",
    "travel",
)

BRONZE_PARTITION_COLS = ["year", "month"]
SILVER_PARTITION_COLS = ["transaction_date"]
GOLD_PARTITION_COLS = ["report_date"]
