variable "environment" {
  type = string
}

variable "databricks_account_id" {
  type      = string
  sensitive = true
}

variable "bronze_bucket_arn" {
  type = string
}

variable "silver_bucket_arn" {
  type = string
}

variable "gold_bucket_arn" {
  type = string
}

variable "metastore_bucket_arn" {
  type = string
}
