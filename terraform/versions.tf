# Terraform and provider versions. `terraform init` downloads the providers; the exact versions it picked are recorded
# in .terraform.lock.hcl (committed), so every run uses the same ones.
terraform {
  required_version = ">= 1.9"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.100"
    }
  }

  # State: kept locally (terraform.tfstate, gitignored) while this is a demo. In a team the state lives in Azure
  # Storage so everybody (and CI) works with the same one and Azure locks it during an apply:
  #   backend "azurerm" {
  #     resource_group_name  = "rg-terraform-state"
  #     storage_account_name = "<state storage account>"
  #     container_name       = "tfstate"
  #     key                  = "used-cars-pipeline/<environment>.tfstate"
  #   }
}

provider "azurerm" {
  features {
    key_vault {
      # A deleted demo Key Vault is purged right away, so the same name can be used again after `terraform destroy`.
      purge_soft_delete_on_destroy = true
    }
  }
  subscription_id = var.subscription_id
}

# The Databricks provider talks to the workspace created in databricks.tf (its URL is known only after it exists),
# with the Azure login of the person or CI running Terraform.
provider "databricks" {
  host                        = azurerm_databricks_workspace.this.workspace_url
  azure_workspace_resource_id = azurerm_databricks_workspace.this.id
}
