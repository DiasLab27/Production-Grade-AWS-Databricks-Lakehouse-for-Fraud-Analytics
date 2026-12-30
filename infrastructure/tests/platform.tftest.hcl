# Offline tests: no AWS or Databricks access.
mock_provider "aws" {
  override_data {
    target = module.unity_catalog.data.aws_caller_identity.current
    values = { account_id = "111122223333" }
  }
  override_data {
    target = module.unity_catalog.data.aws_iam_policy_document.unity_catalog
    values = { json = "{}" }
  }
}

mock_provider "databricks" {
  alias = "account"
  mock_data "databricks_aws_assume_role_policy" {
    defaults = { json = "{}" }
  }
  mock_data "databricks_aws_crossaccount_policy" {
    defaults = { json = "{}" }
  }
  mock_data "databricks_aws_unity_catalog_assume_role_policy" {
    defaults = { json = "{}" }
  }
}

mock_provider "databricks" {
  alias = "workspace"
}

variables {
  environment           = "dev"
  databricks_account_id = "00000000-0000-0000-0000-000000000000"
  metastore_id          = "00000000-0000-0000-0000-000000000001"
  catalog_name          = "lakehouse_catalog_dev"
  schema_prefix         = "dev"
  vpc_id                = "vpc-1"
  subnet_ids            = ["subnet-1", "subnet-2"]
  security_group_ids    = ["sg-1"]
}

run "names_match_the_bundle" {
  command = plan

  assert {
    condition     = jsonencode(output.schema_names) == jsonencode({ bronze = "bronze_dev", gold = "gold_dev", silver = "silver_dev" })
    error_message = "The schema names must match schema_prefix in databricks/bundle.yml."
  }

  assert {
    condition     = output.data_bucket_names["bronze"] == "lakehouse-bronze-dev"
    error_message = "The bronze bucket must match s3_bronze_source_path in databricks/bundle.yml."
  }
}

run "one_subnet_is_refused" {
  command = plan

  variables {
    subnet_ids = ["subnet-1"]
  }

  expect_failures = [var.subnet_ids]
}
