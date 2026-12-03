# Input variables. The values per environment are in envs/<environment>.tfvars; nothing here is a secret.

variable "subscription_id" {
  description = "Azure subscription the resources are created in."
  type        = string
}

variable "environment" {
  description = "Environment name, part of every resource name: dev or prod."
  type        = string

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be dev or prod."
  }
}

variable "location" {
  description = "Azure region."
  type        = string
  default     = "westeurope"
}

variable "end_date" {
  description = "Value of the EndDate tag the Azure policy of the sponsorship subscription requires on every resource (yyyy-MM-dd)."
  type        = string

  validation {
    condition     = can(regex("^\\d{4}-\\d{2}-\\d{2}$", var.end_date))
    error_message = "end_date must be a date in the format yyyy-MM-dd."
  }
}

variable "pipeline_sp_client_id" {
  description = "Application (client) id of the existing service principal sp-used-cars-pipeline (Databricks reads storage with it)."
  type        = string
}

variable "pipeline_sp_object_id" {
  description = "Object id of the same service principal (role assignments use the object id)."
  type        = string
}

variable "azure_databricks_sp_object_id" {
  description = "Object id of the AzureDatabricks first-party application in this tenant (reads the Key Vault for the secret scope)."
  type        = string
}

variable "cluster_node_type" {
  description = "VM size of the single node cluster."
  type        = string
  default     = "Standard_DS3_v2"
}

variable "cluster_spark_version" {
  description = "Databricks Runtime of the cluster (Runtime 18 = Spark 4.1, like the tests). List: databricks clusters spark-versions."
  type        = string
  default     = "18.0.x-scala2.13"
}

variable "cluster_user" {
  description = "The user the dedicated (single user) cluster belongs to; the Jobs run as this user."
  type        = string
}
