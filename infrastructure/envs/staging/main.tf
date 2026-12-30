module "lakehouse" {
  source = "../../"

  providers = {
    databricks.account   = databricks.account
    databricks.workspace = databricks.workspace
  }

  environment           = "staging"
  aws_region            = var.aws_region
  databricks_account_id = var.databricks_account_id
  metastore_id          = var.metastore_id
  catalog_name          = "lakehouse_catalog_staging"
  schema_prefix         = "staging"
  vpc_id                = var.vpc_id
  subnet_ids            = var.subnet_ids
  security_group_ids    = var.security_group_ids
}

output "workspace_url" {
  description = "Value of targets.staging.workspace.host in databricks/bundle.yml"
  value       = module.lakehouse.workspace_url
}
