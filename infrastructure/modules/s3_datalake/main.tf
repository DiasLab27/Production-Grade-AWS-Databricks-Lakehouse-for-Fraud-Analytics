locals {
  # Layers that hold tables. The workspace bucket is for Databricks itself.
  layers  = toset(["bronze", "silver", "gold"])
  buckets = toset(["bronze", "silver", "gold", "workspace"])
}

resource "aws_s3_bucket" "this" {
  for_each = local.buckets

  bucket = "${var.bucket_prefix}-${each.key}-${var.environment}"
}

resource "aws_s3_bucket_versioning" "this" {
  for_each = local.layers

  bucket = aws_s3_bucket.this[each.key].id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each = local.buckets

  bucket                  = aws_s3_bucket.this[each.key].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Databricks stores workspace files in this bucket.
data "databricks_aws_bucket_policy" "workspace" {
  bucket = aws_s3_bucket.this["workspace"].bucket
}

resource "aws_s3_bucket_policy" "workspace" {
  bucket = aws_s3_bucket.this["workspace"].id
  policy = data.databricks_aws_bucket_policy.workspace.json

  depends_on = [aws_s3_bucket_public_access_block.this]
}

# Versioning keeps every deleted file. Without this rule, erased personal data would stay forever.
resource "aws_s3_bucket_lifecycle_configuration" "this" {
  for_each = local.layers

  bucket = aws_s3_bucket.this[each.key].id

  rule {
    id     = "remove-old-versions"
    status = "Enabled"
    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 14
    }
    expiration {
      expired_object_delete_marker = true
    }
  }

  dynamic "rule" {
    for_each = each.key == "bronze" ? [1] : []
    content {
      id     = "archive-old-raw-files"
      status = "Enabled"

      # Raw files only. A Delta table with archived files cannot be read any more.
      filter {
        prefix = "raw/"
      }

      transition {
        days          = 90
        storage_class = "STANDARD_IA"
      }
      transition {
        days          = 365
        storage_class = "GLACIER"
      }
    }
  }
}
