output "instance_profile_arn" {
  description = "IAM instance profile ARN for Databricks cluster nodes"
  value       = aws_iam_instance_profile.databricks.arn
}

output "cross_account_role_arn" {
  description = "Cross-account IAM role ARN for Databricks control plane"
  value       = aws_iam_role.cross_account.arn
}

output "unity_catalog_role_arn" {
  description = "IAM role ARN for Unity Catalog metastore access"
  value       = aws_iam_role.unity_catalog.arn
}
