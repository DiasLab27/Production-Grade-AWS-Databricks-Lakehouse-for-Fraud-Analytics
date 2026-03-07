terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.38"
    }
  }

  backend "s3" {
    bucket         = "lakehouse-terraform-state"
    key            = "aws-databricks-lakehouse/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "lakehouse-terraform-lock"
    encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "lakehouse-platform"
      ManagedBy   = "terraform"
      Environment = var.environment
    }
  }
}

provider "databricks" {
  host  = var.databricks_host
  token = var.databricks_token
}
