module "lakehouse" {
  source = "../../"

  environment           = "staging"
  aws_region            = "us-east-1"
  databricks_host       = var.databricks_host
  databricks_token      = var.databricks_token
  databricks_account_id = var.databricks_account_id
  catalog_name          = "lakehouse_catalog_staging"
  s3_bucket_prefix      = "lakehouse"
}
