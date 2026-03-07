resource "databricks_mws_credentials" "this" {
  account_id       = var.databricks_account_id
  credentials_name = "lakehouse-credentials-${var.environment}"
  role_arn         = var.cross_account_role_arn
}

resource "databricks_mws_storage_configurations" "this" {
  account_id                 = var.databricks_account_id
  storage_configuration_name = "lakehouse-storage-${var.environment}"
  bucket_name                = var.root_storage_bucket
}

resource "databricks_mws_networks" "this" {
  account_id   = var.databricks_account_id
  network_name = "lakehouse-network-${var.environment}"
  vpc_id       = var.vpc_id
  subnet_ids   = var.subnet_ids
  security_group_ids = var.security_group_ids
}

resource "databricks_mws_workspaces" "this" {
  account_id     = var.databricks_account_id
  workspace_name = "lakehouse-${var.environment}"
  aws_region     = var.aws_region

  credentials_id           = databricks_mws_credentials.this.credentials_id
  storage_configuration_id = databricks_mws_storage_configurations.this.storage_configuration_id
  network_id               = databricks_mws_networks.this.network_id

  token {
    comment = "Terraform provisioned token"
  }
}

resource "databricks_instance_profile" "this" {
  instance_profile_arn = var.instance_profile_arn
  skip_validation      = false
}
