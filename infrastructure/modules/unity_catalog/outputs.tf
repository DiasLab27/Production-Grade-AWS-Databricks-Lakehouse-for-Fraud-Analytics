output "catalog_name" {
  description = "Catalog of the environment"
  value       = databricks_catalog.this.name
}

output "schema_names" {
  description = "Layer => schema name"
  value       = { for layer, schema in databricks_schema.layer : layer => schema.name }
}
