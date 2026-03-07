variable "environment" {
  description = "Deployment environment"
  type        = string
}

variable "bucket_prefix" {
  description = "Prefix applied to all bucket names"
  type        = string
}

variable "aws_region" {
  description = "AWS region"
  type        = string
}
