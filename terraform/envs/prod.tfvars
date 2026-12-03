# Settings of the prod environment. Fictional ids (all zeros): the project has no subscription at the moment.
# Nothing here is a secret; the client secret is set in the Key Vault by hand (see keyvault.tf).
subscription_id               = "00000000-0000-0000-0000-000000000000"
environment                   = "prod"
end_date                      = "2026-12-31"
pipeline_sp_client_id         = "00000000-0000-0000-0000-000000000000"
pipeline_sp_object_id         = "00000000-0000-0000-0000-000000000000"
azure_databricks_sp_object_id = "00000000-0000-0000-0000-000000000000"
cluster_user                  = "developer@example.com"
