module "lakehouse" {
  source = "../../"

  providers = {
    databricks.account   = databricks.account
    databricks.workspace = databricks.workspace
  }

  environment           = "prod"
  aws_region            = var.aws_region
  databricks_account_id = var.databricks_account_id
  metastore_id          = var.metastore_id
  catalog_name          = "lakehouse_catalog"
  schema_prefix         = "main"
  vpc_id                = var.vpc_id
  subnet_ids            = var.subnet_ids
  security_group_ids    = var.security_group_ids
}

output "workspace_url" {
  description = "Value of targets.prod.workspace.host in databricks/bundle.yml"
  value       = module.lakehouse.workspace_url
}
