output "bronze_bucket_name" {
  description = "S3 bucket name for Bronze (raw) data"
  value       = module.s3_datalake.bronze_bucket_name
}

output "silver_bucket_name" {
  description = "S3 bucket name for Silver (cleansed) data"
  value       = module.s3_datalake.silver_bucket_name
}

output "gold_bucket_name" {
  description = "S3 bucket name for Gold (aggregated) data"
  value       = module.s3_datalake.gold_bucket_name
}

output "metastore_bucket_name" {
  description = "S3 bucket name for the Unity Catalog metastore"
  value       = module.s3_datalake.metastore_bucket_name
}

output "instance_profile_arn" {
  description = "IAM instance profile ARN to be referenced in DABs cluster config"
  value       = module.iam_roles.instance_profile_arn
}

output "databricks_workspace_url" {
  description = "Databricks workspace URL"
  value       = module.databricks_workspace.workspace_url
}

output "unity_catalog_metastore_id" {
  description = "Unity Catalog metastore ID"
  value       = module.unity_catalog.metastore_id
}
