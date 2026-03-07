resource "databricks_metastore" "this" {
  name          = "lakehouse-metastore-${var.environment}"
  storage_root  = "s3://${var.metastore_bucket}/unity-catalog"
  owner         = var.metastore_owner
  force_destroy = var.environment != "prod"
}

resource "databricks_metastore_data_access" "this" {
  metastore_id = databricks_metastore.this.id
  name         = "lakehouse-uc-access-${var.environment}"
  aws_iam_role {
    role_arn = var.metastore_role_arn
  }
  is_default = true
}

resource "databricks_metastore_assignment" "this" {
  metastore_id         = databricks_metastore.this.id
  workspace_id         = var.workspace_id
  default_catalog_name = var.catalog_name
}

resource "databricks_catalog" "this" {
  metastore_id = databricks_metastore.this.id
  name         = var.catalog_name
  comment      = "Lakehouse catalog for the ${var.environment} environment"

  depends_on = [databricks_metastore_assignment.this]
}

resource "databricks_schema" "bronze" {
  catalog_name = databricks_catalog.this.name
  name         = "bronze_main"
  comment      = "Bronze layer – raw ingested data"
}

resource "databricks_schema" "silver" {
  catalog_name = databricks_catalog.this.name
  name         = "silver_main"
  comment      = "Silver layer – cleansed and transformed data"
}

resource "databricks_schema" "gold" {
  catalog_name = databricks_catalog.this.name
  name         = "gold_main"
  comment      = "Gold layer – business-level aggregations and KPIs"
}

resource "databricks_external_location" "bronze_s3" {
  name            = "bronze-external-location-${var.environment}"
  url             = "s3://${var.bronze_bucket}"
  credential_name = databricks_metastore_data_access.this.name
  comment         = "External location for Bronze S3 bucket"
}
