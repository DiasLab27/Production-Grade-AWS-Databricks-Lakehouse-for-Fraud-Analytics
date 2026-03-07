variable "environment" { type = string }
variable "aws_region" { type = string }
variable "databricks_account_id" { type = string; sensitive = true }
variable "cross_account_role_arn" { type = string }
variable "root_storage_bucket" { type = string }
variable "instance_profile_arn" { type = string }
variable "vpc_id" { type = string; default = "" }
variable "subnet_ids" { type = list(string); default = [] }
variable "security_group_ids" { type = list(string); default = [] }
