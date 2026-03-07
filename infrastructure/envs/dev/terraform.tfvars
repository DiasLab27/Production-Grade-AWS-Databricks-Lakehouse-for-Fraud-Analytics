# Dev environment – fill in your actual values or use env vars / Vault
# NEVER commit real secrets to git – use environment variables:
#   export TF_VAR_databricks_host="https://dbc-dev.cloud.databricks.com"
#   export TF_VAR_databricks_token="<token>"
#   export TF_VAR_databricks_account_id="<account_id>"

environment      = "dev"
aws_region       = "us-east-1"
s3_bucket_prefix = "lakehouse"
catalog_name     = "lakehouse_catalog_dev"
