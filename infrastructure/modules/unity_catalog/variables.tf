variable "environment" {
  description = "Deployment environment"
  type        = string
}

variable "catalog_name" {
  description = "Catalog name"
  type        = string
}

variable "schema_prefix" {
  description = "Suffix of the layer schemas"
  type        = string
}

variable "metastore_id" {
  description = "Metastore of the region"
  type        = string
}

variable "workspace_id" {
  description = "Workspace attached to the metastore"
  type        = string
}

variable "bucket_names" {
  description = "Layer => bucket name"
  type        = map(string)
}

variable "bucket_arns" {
  description = "Layer => bucket ARN"
  type        = map(string)
}
