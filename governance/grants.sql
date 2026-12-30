-- =============================================================================
-- Access rights and column masks
-- Run after the first pipeline run: the masks need the Silver table.
-- Apply with: make governance-grants ENV=dev
-- Group names must match your Databricks account groups.
--
-- The identity that runs the pipelines must be a member of data-engineering:
-- during a refresh the masks are evaluated with its rights, and a masked card
-- number would mix different cardholders in Gold.
-- =============================================================================

-- Catalog
GRANT USE CATALOG ON CATALOG ${catalog_name} TO `data-engineering`;
GRANT USE CATALOG ON CATALOG ${catalog_name} TO `data-analysts`;
GRANT USE CATALOG ON CATALOG ${catalog_name} TO `data-scientists`;
GRANT USE CATALOG ON CATALOG ${catalog_name} TO `bi-team`;
GRANT CREATE SCHEMA ON CATALOG ${catalog_name} TO `data-engineering`;

-- Bronze: engineers only (raw personal and card data)
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA ${catalog_name}.bronze_${schema_prefix} TO `data-engineering`;

-- Silver
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE FUNCTION ON SCHEMA ${catalog_name}.silver_${schema_prefix} TO `data-engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog_name}.silver_${schema_prefix} TO `data-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog_name}.silver_${schema_prefix} TO `data-scientists`;

-- Gold: widest access, no card number and no name
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA ${catalog_name}.gold_${schema_prefix} TO `data-engineering`;
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog_name}.gold_${schema_prefix} TO `data-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog_name}.gold_${schema_prefix} TO `data-scientists`;
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog_name}.gold_${schema_prefix} TO `bi-team`;

-- Audit: engineers read everything, and write only the erasure log
GRANT USE SCHEMA, SELECT ON SCHEMA ${catalog_name}.audit TO `data-engineering`;
GRANT MODIFY ON TABLE ${catalog_name}.audit.erasure_log TO `data-engineering`;

-- The external locations and their access rights are managed by Terraform.

-- Silver card number: last 4 digits for everyone except engineers
CREATE OR REPLACE FUNCTION ${catalog_name}.silver_${schema_prefix}.mask_cc_num(cc_num STRING)
  RETURN CASE
    WHEN is_account_group_member('data-engineering') THEN cc_num
    ELSE CONCAT('************', RIGHT(cc_num, 4))
  END;

ALTER STREAMING TABLE ${catalog_name}.silver_${schema_prefix}.silver_transactions
  ALTER COLUMN cc_num SET MASK ${catalog_name}.silver_${schema_prefix}.mask_cc_num;

-- Silver cardholder name: hidden except for engineers and data scientists
CREATE OR REPLACE FUNCTION ${catalog_name}.silver_${schema_prefix}.mask_cardholder_name(cardholder_name STRING)
  RETURN CASE
    WHEN is_account_group_member('data-engineering')
      OR is_account_group_member('data-scientists') THEN cardholder_name
    ELSE '*** ***'
  END;

ALTER STREAMING TABLE ${catalog_name}.silver_${schema_prefix}.silver_transactions
  ALTER COLUMN cardholder_name SET MASK ${catalog_name}.silver_${schema_prefix}.mask_cardholder_name;

-- Gold needs no mask: cardholder_360 holds a token instead of the card number.
