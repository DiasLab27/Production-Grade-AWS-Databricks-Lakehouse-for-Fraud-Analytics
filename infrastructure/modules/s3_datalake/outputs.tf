output "bronze_bucket_name" { value = aws_s3_bucket.bronze.bucket }
output "silver_bucket_name" { value = aws_s3_bucket.silver.bucket }
output "gold_bucket_name"   { value = aws_s3_bucket.gold.bucket }
output "metastore_bucket_name" { value = aws_s3_bucket.metastore.bucket }
output "workspace_bucket_name" { value = aws_s3_bucket.workspace.bucket }

output "bronze_bucket_arn"    { value = aws_s3_bucket.bronze.arn }
output "silver_bucket_arn"    { value = aws_s3_bucket.silver.arn }
output "gold_bucket_arn"      { value = aws_s3_bucket.gold.arn }
output "metastore_bucket_arn" { value = aws_s3_bucket.metastore.arn }
