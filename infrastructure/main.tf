module "s3_datalake" {
  source = "./modules/s3_datalake"

  providers = {
    databricks = databricks.account
  }

  environment   = var.environment
  bucket_prefix = var.s3_bucket_prefix
}

module "iam_roles" {
  source = "./modules/iam_roles"

  providers = {
    databricks = databricks.account
  }

  environment           = var.environment
  databricks_account_id = var.databricks_account_id
}

module "databricks_workspace" {
  source = "./modules/databricks_workspace"

  providers = {
    databricks = databricks.account
  }

  environment            = var.environment
  aws_region             = var.aws_region
  databricks_account_id  = var.databricks_account_id
  cross_account_role_arn = module.iam_roles.cross_account_role_arn
  root_storage_bucket    = module.s3_datalake.workspace_bucket_name
  vpc_id                 = var.vpc_id
  subnet_ids             = var.subnet_ids
  security_group_ids     = var.security_group_ids
}

module "unity_catalog" {
  source = "./modules/unity_catalog"

  providers = {
    databricks.account   = databricks.account
    databricks.workspace = databricks.workspace
  }

  environment   = var.environment
  catalog_name  = var.catalog_name
  schema_prefix = var.schema_prefix
  metastore_id  = var.metastore_id
  workspace_id  = module.databricks_workspace.workspace_id
  bucket_names  = module.s3_datalake.data_bucket_names
  bucket_arns   = module.s3_datalake.data_bucket_arns
}
