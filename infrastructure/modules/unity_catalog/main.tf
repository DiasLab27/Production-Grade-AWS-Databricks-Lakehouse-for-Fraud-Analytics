locals {
  layers = {
    bronze = "Raw credit card transactions, engineers only"
    silver = "Cleansed, deduplicated and enriched transactions"
    gold   = "Business indicators"
  }
}

resource "databricks_metastore_assignment" "this" {
  provider = databricks.account

  metastore_id = var.metastore_id
  workspace_id = var.workspace_id
}

resource "databricks_storage_credential" "lake" {
  provider = databricks.workspace

  name           = "lakehouse-uc-access-${var.environment}"
  comment        = "Access to the data buckets of ${var.environment}. Managed by Terraform."
  isolation_mode = "ISOLATION_MODE_ISOLATED" # a prod credential must not be usable from dev

  aws_iam_role {
    role_arn = local.role_arn
  }

  # The role is created just after, with the external ID of this credential.
  skip_validation = true

  depends_on = [databricks_metastore_assignment.this]
}

resource "databricks_external_location" "layer" {
  provider = databricks.workspace
  for_each = local.layers

  name            = "lakehouse-${each.key}-${var.environment}"
  url             = "s3://${var.bucket_names[each.key]}"
  credential_name = databricks_storage_credential.lake.name
  comment         = "Bucket of the ${each.key} layer. Managed by Terraform."
  isolation_mode  = "ISOLATION_MODE_ISOLATED"

  depends_on = [aws_iam_role_policy.unity_catalog]
}

resource "databricks_catalog" "this" {
  provider = databricks.workspace

  name         = var.catalog_name
  comment      = "Lakehouse catalog for the ${var.environment} environment"
  storage_root = "${databricks_external_location.layer["gold"].url}/catalog"
}

# Each layer keeps its tables in its own bucket, away from the raw files.
resource "databricks_schema" "layer" {
  provider = databricks.workspace
  for_each = local.layers

  catalog_name = databricks_catalog.this.name
  name         = "${each.key}_${var.schema_prefix}"
  comment      = each.value
  storage_root = "${databricks_external_location.layer[each.key].url}/managed"
}

resource "databricks_grant" "raw_files" {
  provider = databricks.workspace

  external_location = databricks_external_location.layer["bronze"].id
  principal         = "data-engineering"
  privileges        = ["READ_FILES", "WRITE_FILES"]
}

# Holds card-token-key. The value is written once, outside Terraform, so that it
# never appears in the state: see infrastructure/README.md.
resource "databricks_secret_scope" "lakehouse" {
  provider = databricks.workspace

  name = "lakehouse-scope"

  depends_on = [databricks_metastore_assignment.this]
}
