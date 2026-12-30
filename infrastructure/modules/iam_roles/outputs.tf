output "cross_account_role_arn" {
  description = "Role used by the Databricks control plane"
  value       = aws_iam_role.cross_account.arn

  # The workspace checks the permissions when it is created.
  depends_on = [aws_iam_role_policy.cross_account]
}
