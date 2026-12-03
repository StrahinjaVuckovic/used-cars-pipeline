# Shared names and tags of one environment, and the resource group that holds everything.

locals {
  # e.g. used-cars-dev; storage account and Key Vault names have stricter rules, see storage.tf and keyvault.tf
  name = "used-cars-${var.environment}"

  tags = {
    EndDate     = var.end_date # required by the Azure policy of the subscription
    project     = "used-cars-pipeline"
    environment = var.environment
    managed_by  = "terraform"
  }
}

# Who runs Terraform: its tenant id is needed by the Key Vault, its object id gets the right to write secrets.
data "azurerm_client_config" "current" {}

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = local.tags
}
