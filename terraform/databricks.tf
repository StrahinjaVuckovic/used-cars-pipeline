# Databricks: the workspace (Azure resource) and, inside it through the Databricks provider, the cluster and the
# Key Vault-backed secret scope. The Jobs are NOT here: they are deployed by the Databricks Asset Bundle
# (databricks.yml), which finds this cluster by its name. Terraform builds the platform, the bundle the pipelines.

resource "azurerm_databricks_workspace" "this" {
  name                        = "dbw-${local.name}"
  resource_group_name         = azurerm_resource_group.this.name
  location                    = azurerm_resource_group.this.location
  sku                         = "standard" # Premium would add access control, at a higher price
  managed_resource_group_name = "rg-${local.name}-databricks-managed"
  tags                        = local.tags
}

# The all-purpose cluster: single node, Photon off, stops after 25 idle minutes (keeps the cost low).
resource "databricks_cluster" "pipeline" {
  cluster_name            = "used-cars-cluster" # the bundle variable cluster_id looks the cluster up by this name
  spark_version           = var.cluster_spark_version
  node_type_id            = var.cluster_node_type
  num_workers             = 0
  autotermination_minutes = 25
  runtime_engine          = "STANDARD" # no Photon
  data_security_mode      = "SINGLE_USER"
  single_user_name        = var.cluster_user

  spark_conf = {
    "spark.databricks.cluster.profile" = "singleNode"
    "spark.master"                     = "local[*]"
  }

  custom_tags = {
    ResourceClass = "SingleNode"
  }
}

# Secret scope backed by the Key Vault: dbutils.secrets.get("key-vault-secrets", ...) in 00_config reads the vault.
# Azure allows creating such a scope only with a user login (not a service principal).
resource "databricks_secret_scope" "key_vault" {
  name = "key-vault-secrets"

  keyvault_metadata {
    resource_id = azurerm_key_vault.this.id
    dns_name    = azurerm_key_vault.this.vault_uri
  }
}
