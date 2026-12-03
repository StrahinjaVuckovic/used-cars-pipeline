# Infrastructure as Code with Terraform

The Azure platform of the project (resource group, ADLS Gen2, Key Vault, Data Factory, Databricks workspace,
cluster, secret scope, role assignments) described as code in `terraform/`. Until now these resources were created
by hand in the Azure portal; with Terraform one command creates the whole environment, and another removes it.

**Status:** written and checked without Azure (`terraform validate`, GitHub workflow `terraform.yml`, pytest
`tests/test_terraform.py`). **Never applied:** the project has no subscription at the moment (sponsorship ended),
so the ids in `envs/*.tfvars` are fictional zeros.

## Terraform and the Databricks Asset Bundle

| | Terraform (`terraform/`) | Databricks Asset Bundle (`databricks.yml`) |
|---|---|---|
| Builds | the platform: Azure resources, cluster, secret scope | what runs on it: the five Databricks Jobs and the notebooks |
| Talks to | Azure Resource Manager + the Databricks workspace | the Databricks workspace |
| Order | first | second: needs the workspace and finds the cluster by its name `used-cars-cluster` |

`tests/test_terraform.py` checks these agreements: the cluster name is the one the bundle looks up, the secret scope
and the Key Vault secret names are the ones `00_config` reads.

## What is created

| File | Resources |
|---|---|
| `main.tf` | resource group `rg-used-cars-<env>`, shared tags (`EndDate` required by the subscription policy, `environment`, `managed_by`) |
| `storage.tf` | storage account `sausedcars<env>` with hierarchical namespace (ADLS Gen2), containers `landing`, `bronze`, `silver`, `gold`; role *Storage Blob Data Contributor* for the pipeline service principal and for the ADF managed identity |
| `keyvault.tf` | Key Vault `kv-used-cars-<env>` (RBAC model); *Key Vault Secrets Officer* for whoever runs Terraform, *Key Vault Secrets User* for the AzureDatabricks application; secrets `client-id` and `tenant-id` |
| `adf.tf` | Data Factory `adf-used-cars-<env>` with a managed identity; linked services `ls_adls` (storage) and `ls_databricks` (workspace + cluster), both with the managed identity |
| `databricks.tf` | workspace `dbw-used-cars-<env>` (Standard tier); single node cluster `used-cars-cluster` (Photon off, stops after 25 minutes, single user); secret scope `key-vault-secrets` backed by the Key Vault |
| `outputs.tf` | workspace URL (for `databricks auth login` and the bundle), storage endpoint, Key Vault URI, cluster id, factory name |

**Deliberately not in Terraform:**

- **The client secret.** Every value Terraform writes is also stored in its state file, so the secret would leave
  the Key Vault. It is set once by hand: `az keyvault secret set --vault-name <vault> --name client-secret --value ...`.
- **The service principal** `sp-used-cars-pipeline`: creating Entra ID applications needs directory admin rights.
  Terraform gets its ids as variables.
- **The ADF pipelines and the Databricks Jobs:** the pipelines are built in ADF Studio (JSON in `adf/`, ADF Git
  integration would deploy them), the Jobs are deployed by the bundle.

## Environments

The same code with a different file of values: `envs/dev.tfvars` and `envs/prod.tfvars` differ only in
`environment`, which becomes part of every name (`rg-used-cars-dev`, `rg-used-cars-prod`, ...). Each environment
has its own state, its own resources and nothing shared, so a dev change can never touch production. The bundle
targets dev/prod then deploy into the matching workspace.

## How it would run (with a subscription)

```bash
cd terraform
az login                                            # the person running it; Terraform uses this Azure login
terraform init                                      # downloads the providers (versions in .terraform.lock.hcl)
terraform plan  -var-file=envs/dev.tfvars -out=dev.tfplan   # what would be created/changed/deleted; changes nothing
terraform apply dev.tfplan                          # does exactly what the plan showed
az keyvault secret set --vault-name kv-used-cars-dev --name client-secret --value <secret>   # by hand, once
terraform output databricks_workspace_url           # then: databricks auth login --host <url>, bundle deploy -t dev
terraform destroy -var-file=envs/dev.tfvars         # removes the whole environment (saves the credits)
```

`terraform plan` compares three things: the code, the state file (what Terraform created earlier) and the real
resources in Azure. A resource changed by hand in the portal shows up in the plan as a difference (drift).

**State.** Terraform remembers what it created in `terraform.tfstate` (gitignored: it can contain sensitive values).
Locally that is fine for a demo; in a team the state lives in an Azure Storage container (`backend "azurerm"`,
commented in `versions.tf`) so everybody and CI use the same state, locked during an `apply`.

**Existing resources.** The resources created by hand would be adopted with `import` blocks (Terraform 1.5+) instead
of being created again, the same idea as `bundle deployment bind` for the Jobs. Not done: there is no subscription.

## Checks without Azure

- `terraform fmt -check`: formatting.
- `terraform init -backend=false` + `terraform validate`: syntax, required and unknown arguments of every resource,
  types, references between resources (e.g. `azurerm_storage_account.lake.id`). It downloads the providers but does
  not log in to Azure.
- GitHub Actions `.github/workflows/terraform.yml` runs both on every push that changes `terraform/`.
- `tests/test_terraform.py` (pytest, also in CI): Terraform ↔ bundle ↔ notebooks agreements (cluster name, secret
  scope, secret names), the four containers, the tags on every taggable resource, dev/prod differing only in the
  environment, no secret value in the code.

Not checkable without a subscription: names already taken in Azure (storage account and Key Vault names are global),
policy rules, quotas, whether the role assignments are allowed, and the apply itself.

## CI/CD in a team

```
pull request that changes terraform/  ──►  fmt + validate + terraform plan (posted on the PR for review)
merge to main                          ──►  terraform apply (dev automatically, prod after an approval)
```

CI logs in to Azure as a service principal (secrets in GitHub, or OIDC federated credentials without a secret), and
the state is in the remote backend.
