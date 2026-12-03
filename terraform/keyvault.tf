# Key Vault with the Azure RBAC permission model. Terraform creates the vault and the two non-secret values;
# the client secret is NOT managed here: a value written by Terraform would also be stored in its state file.
# It is set once by hand: az keyvault secret set --vault-name <vault> --name client-secret --value <secret>

resource "azurerm_key_vault" "this" {
  name                       = "kv-${local.name}" # 3-24 characters, unique in Azure
  resource_group_name        = azurerm_resource_group.this.name
  location                   = azurerm_resource_group.this.location
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  soft_delete_retention_days = 7
  purge_protection_enabled   = false # a demo vault must be deletable; production would turn this on
  tags                       = local.tags
}

# The person (or CI identity) running Terraform may write secrets.
resource "azurerm_role_assignment" "deployer_secrets" {
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}

# Databricks reads the vault for the Key Vault-backed secret scope (this fixed the 403 Forbidden in the manual setup).
resource "azurerm_role_assignment" "databricks_secrets" {
  scope                = azurerm_key_vault.this.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = var.azure_databricks_sp_object_id
}

# The two values 00_config reads besides the secret: identifiers, not secrets.
resource "azurerm_key_vault_secret" "client_id" {
  name         = "client-id"
  value        = var.pipeline_sp_client_id
  key_vault_id = azurerm_key_vault.this.id
  depends_on   = [azurerm_role_assignment.deployer_secrets]
}

resource "azurerm_key_vault_secret" "tenant_id" {
  name         = "tenant-id"
  value        = data.azurerm_client_config.current.tenant_id
  key_vault_id = azurerm_key_vault.this.id
  depends_on   = [azurerm_role_assignment.deployer_secrets]
}
