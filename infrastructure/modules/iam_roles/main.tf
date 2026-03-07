data "aws_iam_policy_document" "ec2_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "databricks_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::414351767826:root"]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [var.databricks_account_id]
    }
  }
}

# ---------------------------------------------------------------------------
# Instance Profile – attached to Databricks cluster nodes
# ---------------------------------------------------------------------------
resource "aws_iam_role" "instance_profile_role" {
  name               = "lakehouse-instance-profile-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume_role.json
}

resource "aws_iam_policy" "datalake_access" {
  name        = "lakehouse-datalake-access-${var.environment}"
  description = "Grants Databricks cluster nodes read/write access to S3 data lake buckets"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "ReadWriteBronze"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [
          var.bronze_bucket_arn,
          "${var.bronze_bucket_arn}/*",
        ]
      },
      {
        Sid    = "ReadWriteSilver"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [
          var.silver_bucket_arn,
          "${var.silver_bucket_arn}/*",
        ]
      },
      {
        Sid    = "ReadWriteGold"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [
          var.gold_bucket_arn,
          "${var.gold_bucket_arn}/*",
        ]
      },
      {
        Sid    = "ReadMetastore"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:ListBucket"]
        Resource = [
          var.metastore_bucket_arn,
          "${var.metastore_bucket_arn}/*",
        ]
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "datalake_access" {
  role       = aws_iam_role.instance_profile_role.name
  policy_arn = aws_iam_policy.datalake_access.arn
}

resource "aws_iam_instance_profile" "databricks" {
  name = "lakehouse-databricks-${var.environment}"
  role = aws_iam_role.instance_profile_role.name
}

# ---------------------------------------------------------------------------
# Cross-Account Role – allows Databricks control plane to manage EC2
# ---------------------------------------------------------------------------
resource "aws_iam_role" "cross_account" {
  name               = "lakehouse-cross-account-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.databricks_assume_role.json
}

resource "aws_iam_role_policy_attachment" "cross_account_databricks" {
  role       = aws_iam_role.cross_account.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2FullAccess"
}

# ---------------------------------------------------------------------------
# Unity Catalog Role – grants UC metastore access to S3
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "unity_catalog_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::414351767826:root"]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [var.databricks_account_id]
    }
  }
}

resource "aws_iam_role" "unity_catalog" {
  name               = "lakehouse-unity-catalog-${var.environment}"
  assume_role_policy = data.aws_iam_policy_document.unity_catalog_assume.json
}

resource "aws_iam_policy" "unity_catalog_metastore" {
  name = "lakehouse-unity-catalog-metastore-${var.environment}"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
          "s3:ListBucket", "s3:GetBucketLocation",
        ]
        Resource = [
          var.metastore_bucket_arn,
          "${var.metastore_bucket_arn}/*",
        ]
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "unity_catalog" {
  role       = aws_iam_role.unity_catalog.name
  policy_arn = aws_iam_policy.unity_catalog_metastore.arn
}
