locals {
  bucket_names = {
    bronze    = "${var.bucket_prefix}-bronze-${var.environment}"
    silver    = "${var.bucket_prefix}-silver-${var.environment}"
    gold      = "${var.bucket_prefix}-gold-${var.environment}"
    metastore = "${var.bucket_prefix}-metastore-${var.environment}"
    workspace = "${var.bucket_prefix}-workspace-${var.environment}"
  }
}

resource "aws_s3_bucket" "bronze" {
  bucket = local.bucket_names.bronze
}

resource "aws_s3_bucket" "silver" {
  bucket = local.bucket_names.silver
}

resource "aws_s3_bucket" "gold" {
  bucket = local.bucket_names.gold
}

resource "aws_s3_bucket" "metastore" {
  bucket = local.bucket_names.metastore
}

resource "aws_s3_bucket" "workspace" {
  bucket = local.bucket_names.workspace
}

resource "aws_s3_bucket_versioning" "bronze" {
  bucket = aws_s3_bucket.bronze.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_versioning" "silver" {
  bucket = aws_s3_bucket.silver.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_versioning" "gold" {
  bucket = aws_s3_bucket.gold.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "bronze" {
  bucket = aws_s3_bucket.bronze.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "silver" {
  bucket = aws_s3_bucket.silver.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "gold" {
  bucket = aws_s3_bucket.gold.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "metastore" {
  bucket = aws_s3_bucket.metastore.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "all" {
  for_each = {
    bronze    = aws_s3_bucket.bronze.id
    silver    = aws_s3_bucket.silver.id
    gold      = aws_s3_bucket.gold.id
    metastore = aws_s3_bucket.metastore.id
    workspace = aws_s3_bucket.workspace.id
  }

  bucket                  = each.value
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "bronze" {
  bucket = aws_s3_bucket.bronze.id

  rule {
    id     = "archive-old-raw-files"
    status = "Enabled"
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
