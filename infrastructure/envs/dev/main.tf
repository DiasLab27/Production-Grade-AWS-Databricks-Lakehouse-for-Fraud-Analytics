module "lakehouse" {
  source = "../../"

  environment           = "dev"
  aws_region            = "us-east-1"
  databricks_host       = var.databricks_host
  databricks_token      = var.databricks_token
  databricks_account_id = var.databricks_account_id
  catalog_name          = "lakehouse_catalog_dev"
  s3_bucket_prefix      = "lakehouse"
}
