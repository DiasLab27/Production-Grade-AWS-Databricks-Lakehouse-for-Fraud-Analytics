-- =============================================================================
-- Unity Catalog setup
-- Terraform creates the catalog, the medallion schemas, the storage credential and
-- the external locations. This script adds what belongs to the data team.
-- Apply with: make governance-setup ENV=dev
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS ${catalog_name}.audit
  COMMENT 'Audit tables: pipeline run history and data quality metrics';

COMMENT ON SCHEMA ${catalog_name}.bronze_${schema_prefix} IS
  'Bronze layer: raw credit card transactions ingested from S3 with Auto Loader';

COMMENT ON SCHEMA ${catalog_name}.silver_${schema_prefix} IS
  'Silver layer: cleansed, deduplicated and enriched credit card transactions';

COMMENT ON SCHEMA ${catalog_name}.gold_${schema_prefix} IS
  'Gold layer: daily_fraud_summary, cardholder_360, merchant_performance. No card number, no name';

-- Data quality results per run
CREATE TABLE IF NOT EXISTS ${catalog_name}.audit.dlt_data_quality_metrics (
    pipeline_name   STRING    NOT NULL,
    pipeline_layer  STRING    NOT NULL COMMENT 'bronze | silver | gold',
    table_name      STRING    NOT NULL,
    expectation     STRING    NOT NULL,
    passed_count    BIGINT,
    failed_count    BIGINT,
    dropped_count   BIGINT,
    run_date        DATE      NOT NULL,
    run_ts          TIMESTAMP NOT NULL
)
USING DELTA
COMMENT 'Aggregated expectation results per pipeline run'
PARTITIONED BY (run_date);
