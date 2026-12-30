output "data_bucket_names" {
  description = "S3 bucket name of each layer"
  value       = module.s3_datalake.data_bucket_names
}

output "workspace_url" {
  description = "Databricks workspace URL: value of targets.<env>.workspace.host in the bundle"
  value       = module.databricks_workspace.workspace_url
}

output "schema_names" {
  description = "Schema name of each layer"
  value       = module.unity_catalog.schema_names
}
