module "s3_datalake" {
  source = "./modules/s3_datalake"

  environment      = var.environment
  bucket_prefix    = var.s3_bucket_prefix
  aws_region       = var.aws_region
}

module "iam_roles" {
  source = "./modules/iam_roles"

  environment           = var.environment
  bronze_bucket_arn     = module.s3_datalake.bronze_bucket_arn
  silver_bucket_arn     = module.s3_datalake.silver_bucket_arn
  gold_bucket_arn       = module.s3_datalake.gold_bucket_arn
  metastore_bucket_arn  = module.s3_datalake.metastore_bucket_arn
  databricks_account_id = var.databricks_account_id
}

module "databricks_workspace" {
  source = "./modules/databricks_workspace"

  environment              = var.environment
  aws_region               = var.aws_region
  cross_account_role_arn   = module.iam_roles.cross_account_role_arn
  root_storage_bucket      = module.s3_datalake.workspace_bucket_name
  instance_profile_arn     = module.iam_roles.instance_profile_arn
}

module "unity_catalog" {
  source = "./modules/unity_catalog"

  environment          = var.environment
  catalog_name         = var.catalog_name
  metastore_bucket     = module.s3_datalake.metastore_bucket_name
  metastore_role_arn   = module.iam_roles.unity_catalog_role_arn
  databricks_host      = var.databricks_host

  depends_on = [module.databricks_workspace]
}
