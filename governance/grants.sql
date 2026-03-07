-- =============================================================================
-- Unity Catalog RBAC – Grants Script
-- Apply after unity_catalog_setup.sql.
-- Group names must match your AWS IAM groups or Databricks workspace groups.
-- =============================================================================

USE CATALOG lakehouse_catalog;

-- ---------------------------------------------------------------------------
-- Catalog-level grants
-- ---------------------------------------------------------------------------
GRANT USE CATALOG ON CATALOG lakehouse_catalog TO `data-engineering`;
GRANT USE CATALOG ON CATALOG lakehouse_catalog TO `data-analysts`;
GRANT USE CATALOG ON CATALOG lakehouse_catalog TO `data-scientists`;
GRANT USE CATALOG ON CATALOG lakehouse_catalog TO `bi-team`;

GRANT CREATE SCHEMA ON CATALOG lakehouse_catalog TO `data-engineering`;

-- ---------------------------------------------------------------------------
-- Bronze layer – DE only (raw PII, financial data)
-- ---------------------------------------------------------------------------
GRANT USE SCHEMA ON SCHEMA bronze_main TO `data-engineering`;
GRANT SELECT    ON SCHEMA bronze_main TO `data-engineering`;
GRANT MODIFY    ON SCHEMA bronze_main TO `data-engineering`;
GRANT CREATE TABLE ON SCHEMA bronze_main TO `data-engineering`;

-- ---------------------------------------------------------------------------
-- Silver layer
-- ---------------------------------------------------------------------------
GRANT USE SCHEMA ON SCHEMA silver_main TO `data-engineering`;
GRANT USE SCHEMA ON SCHEMA silver_main TO `data-analysts`;
GRANT USE SCHEMA ON SCHEMA silver_main TO `data-scientists`;

GRANT SELECT    ON SCHEMA silver_main TO `data-analysts`;
GRANT SELECT    ON SCHEMA silver_main TO `data-scientists`;
GRANT MODIFY    ON SCHEMA silver_main TO `data-engineering`;
GRANT CREATE TABLE ON SCHEMA silver_main TO `data-engineering`;

-- ---------------------------------------------------------------------------
-- Gold layer – widest access (aggregated, no PII)
-- ---------------------------------------------------------------------------
GRANT USE SCHEMA ON SCHEMA gold_main TO `data-engineering`;
GRANT USE SCHEMA ON SCHEMA gold_main TO `data-analysts`;
GRANT USE SCHEMA ON SCHEMA gold_main TO `data-scientists`;
GRANT USE SCHEMA ON SCHEMA gold_main TO `bi-team`;

GRANT SELECT    ON SCHEMA gold_main TO `data-analysts`;
GRANT SELECT    ON SCHEMA gold_main TO `data-scientists`;
GRANT SELECT    ON SCHEMA gold_main TO `bi-team`;
GRANT MODIFY    ON SCHEMA gold_main TO `data-engineering`;
GRANT CREATE TABLE ON SCHEMA gold_main TO `data-engineering`;

-- ---------------------------------------------------------------------------
-- Audit schema – DE read only
-- ---------------------------------------------------------------------------
GRANT USE SCHEMA ON SCHEMA audit TO `data-engineering`;
GRANT SELECT    ON SCHEMA audit TO `data-engineering`;

-- ---------------------------------------------------------------------------
-- External location access – allows DLT to read/write ADLS Gen2
-- ---------------------------------------------------------------------------
GRANT READ FILES  ON EXTERNAL LOCATION bronze_adls_location TO `data-engineering`;
GRANT WRITE FILES ON EXTERNAL LOCATION bronze_adls_location TO `data-engineering`;

-- ---------------------------------------------------------------------------
-- Column masking – cc_num (credit card number) masked for non-DE roles
-- PCI-DSS requires that PANs are masked when displayed to non-privileged users.
-- ---------------------------------------------------------------------------
CREATE FUNCTION IF NOT EXISTS gold_main.mask_cc_num(cc_num STRING)
  RETURN CASE
    WHEN is_member('data-engineering') THEN cc_num
    ELSE CONCAT('************', RIGHT(cc_num, 4))
  END;

ALTER TABLE gold_main.cardholder_360
  ALTER COLUMN cc_num SET MASK gold_main.mask_cc_num;

-- Also mask cc_num in Silver for non-DE users
CREATE FUNCTION IF NOT EXISTS silver_main.mask_cc_num(cc_num STRING)
  RETURN CASE
    WHEN is_member('data-engineering') THEN cc_num
    ELSE CONCAT('************', RIGHT(cc_num, 4))
  END;

ALTER TABLE silver_main.silver_transactions
  ALTER COLUMN cc_num SET MASK silver_main.mask_cc_num;

-- ---------------------------------------------------------------------------
-- Column masking – cardholder_name masked for non-DE roles (CCPA / GDPR)
-- ---------------------------------------------------------------------------
CREATE FUNCTION IF NOT EXISTS silver_main.mask_cardholder_name(cardholder_name STRING)
  RETURN CASE
    WHEN is_member('data-engineering') OR is_member('data-scientists') THEN cardholder_name
    ELSE '*** ***'
  END;

ALTER TABLE silver_main.silver_transactions
  ALTER COLUMN cardholder_name SET MASK silver_main.mask_cardholder_name;

-- ---------------------------------------------------------------------------
-- Row filter – US state-level data residency isolation
-- Non-DE/non-scientist roles only see transactions from their assigned states.
-- ---------------------------------------------------------------------------
-- CREATE ROW FILTER state_access_filter ON silver_main.silver_transactions
--   (state STRING)
--   RETURN is_member('data-engineering') OR is_member('data-scientists')
--       OR state IN (/* add allowed states for the team */);

-- ALTER TABLE silver_main.silver_transactions
--   SET ROW FILTER state_access_filter ON (state);
