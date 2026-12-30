variable "environment" {
  description = "Deployment environment: dev | staging | prod"
  type        = string

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

variable "databricks_account_id" {
  description = "Databricks account ID"
  type        = string
}

variable "metastore_id" {
  description = "ID of the Unity Catalog metastore of the region. Databricks allows one per region, shared by the environments"
  type        = string
}

variable "catalog_name" {
  description = "Unity Catalog catalog name. Same value as catalog_name in databricks/bundle.yml"
  type        = string
}

variable "schema_prefix" {
  description = "Suffix of the bronze_, silver_ and gold_ schemas. Same value as schema_prefix in databricks/bundle.yml"
  type        = string
}

variable "s3_bucket_prefix" {
  description = "Prefix for all S3 bucket names"
  type        = string
  default     = "lakehouse"
}

variable "vpc_id" {
  description = "VPC that hosts the Databricks clusters"
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets of the clusters, in two availability zones"
  type        = list(string)

  validation {
    condition     = length(var.subnet_ids) >= 2
    error_message = "Databricks needs at least two subnets, in different availability zones."
  }
}

variable "security_group_ids" {
  description = "Security groups of the clusters"
  type        = list(string)
}
