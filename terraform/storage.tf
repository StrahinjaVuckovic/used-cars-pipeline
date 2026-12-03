# ADLS Gen2: one storage account with hierarchical namespace and one container per Medallion layer.

resource "azurerm_storage_account" "lake" {
  name                     = "sausedcars${var.environment}" # 3-24 lower-case letters and digits, unique in Azure
  resource_group_name      = azurerm_resource_group.this.name
  location                 = azurerm_resource_group.this.location
  account_tier             = "Standard"
  account_replication_type = "LRS" # cheapest; production data would use ZRS or GRS
  account_kind             = "StorageV2"
  is_hns_enabled           = true # hierarchical namespace = ADLS Gen2 (real folders, abfss:// paths)

  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

resource "azurerm_storage_container" "layers" {
  for_each = toset(["landing", "bronze", "silver", "gold"])

  name                  = each.key
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# The pipeline service principal reads and writes the lake (Databricks authenticates as it, OAuth client credentials).
resource "azurerm_role_assignment" "pipeline_sp_storage" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = var.pipeline_sp_object_id
}

# ADF copies landing -> Bronze with its own managed identity.
resource "azurerm_role_assignment" "adf_storage" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_data_factory.this.identity[0].principal_id
}
