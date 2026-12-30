terraform {
  required_version = ">= 1.7.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }

  # One state per environment
  backend "s3" {
    bucket         = "lakehouse-terraform-state"
    key            = "aws-databricks-lakehouse/staging/terraform.tfstate"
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
      Environment = "staging"
    }
  }
}

# Databricks sign-in: a service principal, through DATABRICKS_CLIENT_ID and
# DATABRICKS_CLIENT_SECRET or any other method of the provider. No token in the code.
provider "databricks" {
  alias      = "account"
  host       = "https://accounts.cloud.databricks.com"
  account_id = var.databricks_account_id
}

provider "databricks" {
  alias = "workspace"
  host  = module.lakehouse.workspace_url
}
