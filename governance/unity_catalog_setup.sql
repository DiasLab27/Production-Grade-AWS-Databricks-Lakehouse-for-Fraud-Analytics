-- =============================================================================
-- Unity Catalog Setup Script
-- Run once per environment by an account admin.
-- =============================================================================

-- 1. Create the catalog (Terraform typically handles this, but included for
--    manual bootstrapping or CI validation)
CREATE CATALOG IF NOT EXISTS lakehouse_catalog
  COMMENT 'Central catalog for the AWS Databricks Lakehouse Platform';

USE CATALOG lakehouse_catalog;

-- 2. Medallion layer schemas
CREATE SCHEMA IF NOT EXISTS bronze_main
  COMMENT 'Bronze layer: raw credit card transactions ingested from S3 – no transformations';

CREATE SCHEMA IF NOT EXISTS silver_main
  COMMENT 'Silver layer: cleansed, deduplicated, enriched credit card transactions (age, distance_km, cardholder_name, is_fraud_flag)';

CREATE SCHEMA IF NOT EXISTS gold_main
  COMMENT 'Gold layer: daily_fraud_summary, cardholder_360, merchant_performance – no raw PII';

-- 3. Audit / system schema
CREATE SCHEMA IF NOT EXISTS audit
  COMMENT 'Audit tables: DLT event logs, pipeline run history, data quality metrics';

-- 4. Audit table – DLT Data Quality metrics
CREATE TABLE IF NOT EXISTS audit.dlt_data_quality_metrics (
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
COMMENT 'Aggregated DLT expectation results per pipeline run'
PARTITIONED BY (run_date);

-- 5. External location for Bronze S3 raw data
-- (The storage credential must be created first via Terraform / the UI)
CREATE EXTERNAL LOCATION IF NOT EXISTS bronze_s3_location
  URL 's3://lakehouse-bronze-dev/raw/'
  WITH (STORAGE CREDENTIAL lakehouse_uc_access)
  COMMENT 'External location pointing to the Bronze S3 bucket raw data';
