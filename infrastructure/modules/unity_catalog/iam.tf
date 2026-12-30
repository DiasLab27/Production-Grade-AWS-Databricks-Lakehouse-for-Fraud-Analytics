data "aws_caller_identity" "current" {}

locals {
  role_name = "lakehouse-unity-catalog-${var.environment}"
  role_arn  = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.role_name}"
}

# ---------------------------------------------------------------------------
# Unity Catalog role: the only identity that reads and writes the data buckets.
# Clusters hold no access of their own. The storage credential is created first,
# because it gives the external ID that the role must trust.
# ---------------------------------------------------------------------------
data "databricks_aws_unity_catalog_assume_role_policy" "this" {
  provider = databricks.account

  aws_account_id = data.aws_caller_identity.current.account_id
  role_name      = local.role_name
  external_id    = databricks_storage_credential.lake.aws_iam_role[0].external_id
}

resource "aws_iam_role" "unity_catalog" {
  name               = local.role_name
  assume_role_policy = data.databricks_aws_unity_catalog_assume_role_policy.this.json
}

data "aws_iam_policy_document" "unity_catalog" {
  statement {
    sid       = "ReadWriteObjects"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [for arn in values(var.bucket_arns) : "${arn}/*"]
  }

  statement {
    sid       = "ListBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = values(var.bucket_arns)
  }

  # Unity Catalog requires a role that can assume itself.
  statement {
    sid       = "AssumeItself"
    actions   = ["sts:AssumeRole"]
    resources = [local.role_arn]
  }
}

resource "aws_iam_role_policy" "unity_catalog" {
  name   = "data-buckets"
  role   = aws_iam_role.unity_catalog.id
  policy = data.aws_iam_policy_document.unity_catalog.json
}
