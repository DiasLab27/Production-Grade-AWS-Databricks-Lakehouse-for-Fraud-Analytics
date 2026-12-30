# ---------------------------------------------------------------------------
# Cross-account role: lets the Databricks control plane start the clusters.
# The policy is the minimal one published by Databricks for a customer-managed VPC.
# ---------------------------------------------------------------------------
data "databricks_aws_assume_role_policy" "cross_account" {
  external_id = var.databricks_account_id
}

data "databricks_aws_crossaccount_policy" "this" {
  policy_type = "customer"
}

resource "aws_iam_role" "cross_account" {
  name               = "lakehouse-cross-account-${var.environment}"
  assume_role_policy = data.databricks_aws_assume_role_policy.cross_account.json
}

resource "aws_iam_role_policy" "cross_account" {
  name   = "databricks-clusters"
  role   = aws_iam_role.cross_account.id
  policy = data.databricks_aws_crossaccount_policy.this.json
}
