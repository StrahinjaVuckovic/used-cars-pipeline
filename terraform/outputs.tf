# Values printed after `terraform apply` (and readable with `terraform output`), e.g. for the bundle login.

output "resource_group" {
  value = azurerm_resource_group.this.name
}

output "storage_dfs_endpoint" {
  description = "Base of the abfss:// paths in 00_config."
  value       = azurerm_storage_account.lake.primary_dfs_endpoint
}

output "key_vault_uri" {
  value = azurerm_key_vault.this.vault_uri
}

output "databricks_workspace_url" {
  description = "Host for `databricks auth login --host` and the Databricks Asset Bundle."
  value       = "https://${azurerm_databricks_workspace.this.workspace_url}"
}

output "databricks_cluster_id" {
  value = databricks_cluster.pipeline.id
}

output "data_factory_name" {
  value = azurerm_data_factory.this.name
}
