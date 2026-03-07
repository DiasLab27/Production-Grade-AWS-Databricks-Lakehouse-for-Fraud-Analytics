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

variable "databricks_host" {
  description = "Databricks workspace URL (e.g. https://dbc-xxxx.cloud.databricks.com)"
  type        = string
  sensitive   = true
}

variable "databricks_token" {
  description = "Databricks personal access token or service principal token"
  type        = string
  sensitive   = true
}

variable "databricks_account_id" {
  description = "Databricks account ID (used for Unity Catalog metastore)"
  type        = string
  sensitive   = true
}

variable "catalog_name" {
  description = "Unity Catalog catalog name"
  type        = string
  default     = "lakehouse_catalog"
}

variable "s3_bucket_prefix" {
  description = "Prefix for all S3 bucket names"
  type        = string
  default     = "lakehouse"
}

variable "tags" {
  description = "Additional resource tags"
  type        = map(string)
  default     = {}
}
