variable "environment" { type = string }
variable "catalog_name" { type = string }
variable "metastore_bucket" { type = string }
variable "metastore_role_arn" { type = string }
variable "databricks_host" { type = string; sensitive = true }
variable "workspace_id" { type = string; default = "" }
variable "metastore_owner" { type = string; default = "data-engineering-admins" }
variable "bronze_bucket" { type = string; default = "" }
