variable "aws_region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "databricks_account_id" {
  description = "Databricks account ID"
  type        = string
}

variable "metastore_id" {
  description = "Unity Catalog metastore of the region"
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
