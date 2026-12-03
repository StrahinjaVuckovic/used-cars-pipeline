# Azure Data Factory and its connections. The pipelines themselves (pl_daily_master, ...) are not written in
# Terraform: they are built in ADF Studio and kept as JSON in adf/ (ADF Git integration would deploy them).

resource "azurerm_data_factory" "this" {
  name                = "adf-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  tags                = local.tags

  identity {
    type = "SystemAssigned" # the managed identity used for storage and Databricks: no keys or passwords
  }
}

# Storage connection with the managed identity (role assignment adf_storage in storage.tf).
resource "azurerm_data_factory_linked_service_data_lake_storage_gen2" "lake" {
  name                 = "ls_adls"
  data_factory_id      = azurerm_data_factory.this.id
  url                  = azurerm_storage_account.lake.primary_dfs_endpoint
  use_managed_identity = true
}

# Databricks connection with the managed identity and the existing cluster, like ls_databricks in adf/.
resource "azurerm_data_factory_linked_service_azure_databricks" "databricks" {
  name                = "ls_databricks"
  data_factory_id     = azurerm_data_factory.this.id
  adb_domain          = "https://${azurerm_databricks_workspace.this.workspace_url}"
  msi_workspace_id    = azurerm_databricks_workspace.this.id
  existing_cluster_id = databricks_cluster.pipeline.id
}
