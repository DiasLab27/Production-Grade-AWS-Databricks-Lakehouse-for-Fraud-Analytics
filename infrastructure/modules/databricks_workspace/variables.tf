variable "environment" {
  description = "Deployment environment"
  type        = string
}

variable "aws_region" {
  description = "AWS region of the workspace"
  type        = string
}

variable "databricks_account_id" {
  description = "Databricks account ID"
  type        = string
}

variable "cross_account_role_arn" {
  description = "Role used by the Databricks control plane"
  type        = string
}

variable "root_storage_bucket" {
  description = "Root bucket of the workspace"
  type        = string
}

variable "vpc_id" {
  description = "VPC that hosts the clusters"
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets of the clusters"
  type        = list(string)
}

variable "security_group_ids" {
  description = "Security groups of the clusters"
  type        = list(string)
}
