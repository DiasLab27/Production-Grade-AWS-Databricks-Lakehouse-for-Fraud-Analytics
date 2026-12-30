output "data_bucket_names" {
  description = "Layer => bucket name"
  value       = { for layer in local.layers : layer => aws_s3_bucket.this[layer].bucket }
}

output "data_bucket_arns" {
  description = "Layer => bucket ARN"
  value       = { for layer in local.layers : layer => aws_s3_bucket.this[layer].arn }
}

output "workspace_bucket_name" {
  description = "Root bucket of the Databricks workspace"
  value       = aws_s3_bucket.this["workspace"].bucket
}
