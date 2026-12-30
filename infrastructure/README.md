# AWS infrastructure

Terraform creates the S3 buckets, the two IAM roles, the workspace, and the Unity Catalog objects. Pipelines and jobs are deployed by the bundle in `databricks/`.

## Before the first deployment

- An S3 bucket and a DynamoDB table for the Terraform state (names in `envs/*/providers.tf`)
- A VPC with two private subnets and a security group
- A Unity Catalog metastore in the region. Databricks allows one per region, so the environments share it
- A Databricks service principal with the account admin role
- The account groups `data-engineering`, `data-analysts`, `data-scientists` and `bi-team`

## Deploy one environment

1. Replace the `CHANGE_ME` values in `envs/dev/terraform.tfvars`.
2. Export `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`, and sign in to AWS.
3. Run `make infra-init`, `make infra-plan`, then `make infra-apply`. Add `ENV=staging` or `ENV=prod` for the others.
4. Put the `workspace_url` output in `databricks/bundle.yml`.
5. Create the key of the card token, once per environment. Changing it changes every token:

```bash
openssl rand -hex 32 | tr -d '\n' | databricks secrets put-secret lakehouse-scope card-token-key
```

6. Give the identity that runs the pipelines `READ` on this scope, and add it to `data-engineering`.

## Check the code without any cloud access

```bash
make infra-test
```

## Good to know

- A new IAM role can take a minute to become effective. If an external location is refused on the first run, plan and apply again.
- Existing tables of an earlier version: `raw_transactions`, `bronze_transactions` and the quarantine table change type. Drop them once, then run a full refresh of the three pipelines.
