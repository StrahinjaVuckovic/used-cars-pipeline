# CI/CD: branches, environments, automated tests and deployment

How code changes of this project are checked and delivered to Databricks: what exists now, and how the same
project would be run by a team with the usual standards. Written after the mentor's request (2026-12) to look at
CI/CD, branching, environments and Databricks Asset Bundles (DAB).

## Summary

| Part | Status |
|---|---|
| Automated tests (CI) | **Done:** GitHub Actions runs the fast test set on every push to `main` and on pull requests |
| Databricks Asset Bundle (`databricks.yml`, dev/prod targets) | **Done, not deployed yet:** the 5 Jobs as code in `resources/jobs/`, checked by `tests/test_bundle.py` (official schema + project rules) in CI; `validate`/`deploy` wait for a workspace with credits |
| Automated deployment (CD) | **Described only:** needs a Databricks workspace with credits and a service principal secret in GitHub |
| Branches and pull requests | **Described only:** not introduced, see [Branches](#branches) |
| ADF | Changed in ADF Studio, JSON exported by hand to `adf/` |
| Infrastructure as Code (Terraform) | **Written, not applied** (no subscription): the Azure platform in `terraform/`, checked by `terraform validate` in CI; see [terraform.md](terraform.md) |

## How it works now

```
developer (local)            GitHub                         Databricks / ADF
-----------------            ------                         ----------------
change code
run pytest locally  ──push──► main ──► GitHub Actions:      Git folder: Pull main (by hand)
(whole suite, with data/)              pytest (fast set,    Jobs: created in the UI so far; from now on
                                       incl. the bundle)          `databricks bundle deploy` (resources/jobs/)
                                       ✓ / ✗ on the commit  ADF: changed in ADF Studio, JSON copy in adf/
```

- **Source of truth for code** is GitHub (`main`). Databricks only pulls it (Git folder); code is never edited or
  committed from Databricks.
- **CI** (`.github/workflows/tests.yml`): on every push to `main`, on pull requests and by hand. Ubuntu, Java 17,
  Python 3.14, the pinned packages from `requirements.txt`, `python -m pytest`. No secrets; it does not touch Azure or
  Databricks. The source files in `data/` are not in the repository, so the tests that need them are skipped in CI
  (258 passed, 46 skipped, ~6 minutes); the whole suite with the data runs locally before a commit.
- **Jobs:** until now created by hand in the Databricks UI. Their definitions are now a Databricks Asset Bundle
  (`databricks.yml` + `resources/jobs/`), ready to be deployed with one command; the first deploy waits for a
  workspace with credits (see [Databricks Asset Bundle](#databricks-asset-bundle)).
- **ADF pipelines** are created in ADF Studio; the JSON in `adf/` is a copy (documentation).

## Branches

**What a team would use** (trunk-based development with short-lived feature branches):

- `main` = what runs in production. Protected on GitHub: no direct pushes, changes only through a pull request,
  the CI check must be green before merge, optionally one approving review.
- `feature/<short-description>` (e.g. `feature/reliability-mileage`) for every change, branched from `main`, merged
  back within days, then deleted. Small branches keep merges simple.
- `hotfix/<description>` for an urgent production fix, the same way.
- A pull request runs CI on the branch; reviewers see the diff and the test result.

GitFlow (a long-lived `develop` branch plus release branches) is an alternative for products with planned releases;
for a data pipeline that is deployed continuously it adds a second long-lived branch without much benefit.

**Why it is not introduced here:** one developer and the project is in its final phase with few commits left.
Branches and pull requests protect a shared `main` from other people's unchecked changes and give a place for review;
with one developer the same checks happen by running the tests before every commit, and CI now confirms them on
GitHub. Turning it on later is a GitHub setting (Settings → Branches → branch protection rule for `main`: require a
pull request, require the status check `Tests / pytest`).

## Environments

Two environments, the standard minimum. With a Databricks Asset Bundle they are two **targets** of one
`databricks.yml`; the code is the same, only the settings differ:

| | `dev` | `prod` |
|---|---|---|
| Purpose | try a change before it reaches production | the daily pipeline for the analysts |
| Who deploys | the developer, from the terminal | CI/CD after a merge to `main` (service principal) |
| DAB mode | `mode: development`: resource names get a prefix (`[dev <user>] gold`), schedules paused, files in the user's folder | `mode: production`: real names, files in a shared folder |
| Data | `dev_mode = true`: samples, `*_dev` tables | `dev_mode = false`: full data |
| Start | by hand | ADF `pl_daily_master`, daily at 02:00 |
| Permissions | the developer | in a team: the service principal runs the Jobs, developers can view (not possible here, see below) |
| E-mail on a failed `silver_dq` | no | yes (`alert_email`, given at deploy time) |

In a real setup each environment would also have its own storage (or at least its own containers or schemas) and
ideally its own workspace, so a dev run can never overwrite production tables. In this project there is one
workspace and one storage account; the `*_dev` tables are the separation.

## Databricks Asset Bundle

A bundle describes Databricks resources (Jobs, their tasks, parameters, cluster, permissions) as YAML in the
repository and deploys them with the Databricks CLI, which calls the Databricks REST API. The Jobs stop being made by
hand in the UI: the YAML becomes the source of truth, a deleted or changed Job is restored by one deploy, and dev and
prod are the same definition with different settings.

```
databricks.yml                 # the bundle: name, include, sync, variables, targets dev and prod
resources/jobs/                # one file per Job: silver_vehicle_listings, silver_service_events,
                               # silver_exchange_rates, silver_dq, gold
notebooks/                     # the code the Jobs run, uploaded by the deploy (sync excludes everything else)
tests/test_bundle.py           # checks of the bundle without a workspace (run in CI)
tests/bundle/databricks_bundle_schema.json   # official schema, `databricks bundle schema` (CLI v1.28.0)
```

The Job files were exported from the UI ("View as code") and were already in the bundle format; moving them from
`orchestration/` to `resources/jobs/` changed only three things: notebook paths relative to the new folder, the
fixed cluster id → `${var.cluster_id}`, the `dev_mode` default → `${var.dev_mode}`.

**Variables** (`databricks.yml`):

| Variable | Value | Why |
|---|---|---|
| `cluster_id` | `lookup: cluster: used-cars-cluster` | the CLI finds the cluster id by name at deploy time; no id in the code |
| `dev_mode` | `"true"` in dev, `"false"` in prod | default of the `dev_mode` Job parameter (samples vs full data) |
| `alert_email` | no default; prod: `BUNDLE_VAR_alert_email=<address>` | the e-mail of a failed `silver_dq` run is set only in the prod target and the address is never in git |

The workspace host is not in the file: the CLI takes it from `databricks auth login` (or `DATABRICKS_HOST`).

**Deliberate differences from a textbook prod target:**

- **No `run_as` service principal:** `used-cars-cluster` is a dedicated (single user) cluster; it rejects other
  identities (the ADF managed identity got `Single-user check failed`). The Jobs run as their owner, as today. With a
  job cluster or a shared cluster, prod would run as `sp-used-cars-pipeline`.
- **No `permissions` section:** the workspace is Standard tier, which has no access control on Jobs.
- **No schedule:** ADF (`pl_daily_master`) starts the Jobs every day, so the bundle has no `schedule`/trigger.

### Commands

```bash
databricks auth login --host https://<workspace URL>     # once, U2M: log in in the browser
databricks bundle validate -t dev                          # checks the bundle against the workspace
databricks bundle deploy -t dev                            # "[dev <user>] gold", ... in the user's folder
databricks bundle run -t dev gold                          # starts a dev Job (samples, *_dev tables)
databricks bundle destroy -t dev                           # removes the dev copies again
```

**First prod deploy: bind the existing Jobs.** ADF calls the Jobs by ID. A plain prod deploy would create five new
Jobs with new IDs, and ADF would keep starting the old ones. Binding attaches the existing Jobs to the bundle, so the
deploy updates them in place:

| Job (resource key) | Job ID (called by `pl_daily_master`) |
|---|---|
| `silver_vehicle_listings` | 145364358563181 |
| `silver_service_events` | 1000309404951239 |
| `silver_exchange_rates` | 337789193702772 |
| `silver_dq` | 363052312939361 |
| `gold` | 626529156910056 |

```bash
databricks bundle deployment bind silver_vehicle_listings 145364358563181 -t prod
# ... the same for the other four
BUNDLE_VAR_alert_email=<address> databricks bundle deploy -t prod
```

The deploy is incremental: `.databricks/` (gitignored) keeps a snapshot of the last deploy and only changed files are
uploaded. After the switch the Databricks Git folder is no longer needed for the Jobs: the deploy uploads the
notebooks.

### What is checked without a workspace

`tests/test_bundle.py` (pure Python, under a second, part of the fast set and of CI):

- every bundle file against the **official JSON schema** (generated offline with `databricks bundle schema`): wrong
  key names, wrong structure, wrong types;
- targets `dev`/`prod` with the right `mode` and `dev_mode`, the cluster lookup, no host, `alert_email` without a
  value in git (the schema itself allows any `mode` string and extra top-level keys, so these are checked by name);
- every `notebook_path` points to an existing Databricks notebook, every task uses `${var.cluster_id}`;
- every `depends_on` points to a task of the same Job and the task graph has no cycle;
- every Job has `dev_mode` and `ingestion_date`, and every Job parameter is a widget of one of its notebooks;
- every `${var.x}` is declared; no cluster id or e-mail address is written in the bundle;
- the bundle Jobs are exactly the Jobs the ADF master starts, and ADF passes only parameters the Jobs have.

Each check was proven by breaking the files on purpose (wrong path, unknown dependency, parameter typo, wrong key,
wrong mode, undeclared variable): the tests failed every time.

Not checkable without a workspace: that the cluster `used-cars-cluster` exists, the login, and the deploy itself.
`databricks bundle validate -t dev` without a login reads the bundle and stops at authentication (2026-12-02).

## The whole flow (CI/CD)

```
feature branch ──push──► CI: pytest (+ databricks bundle validate)
      │
      └── pull request to main ──► CI green (+ review) ──► merge
                                                           │
                                                           └──► CD: databricks bundle deploy -t prod
                                                                 (service principal, M2M)
```

**CD workflow** (not added: there is no workspace with credits and no secret to deploy with, so it could only fail):

```yaml
# .github/workflows/deploy.yml (outline)
name: Deploy
on:
  workflow_run:                    # after the Tests workflow finished on main
    workflows: [Tests]
    branches: [main]
    types: [completed]
jobs:
  deploy:
    if: github.event.workflow_run.conclusion == 'success'   # only when the tests are green
    runs-on: ubuntu-latest
    environment: prod              # GitHub environment: can require a manual approval
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle deploy -t prod
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          ARM_TENANT_ID: ${{ secrets.AZURE_TENANT_ID }}
          ARM_CLIENT_ID: ${{ secrets.AZURE_CLIENT_ID }}
          ARM_CLIENT_SECRET: ${{ secrets.AZURE_CLIENT_SECRET }}
```

## Authentication

- **U2M (user to machine):** a developer deploys to `dev` from the terminal after `databricks auth login` (browser
  login, token cached locally, never in git).
- **M2M (machine to machine):** CD deploys to `prod` as the service principal `sp-used-cars-pipeline`, not as a
  person. Its client id, tenant id and secret are GitHub Secrets (or, better, GitHub OIDC federated credentials, which
  need no secret at all). Nothing is stored in the repository, the same rule as Key Vault for the pipeline itself.
- In a team the Jobs in `prod` run as the service principal (`run_as`), so they do not stop working when a person
  leaves; here not possible with the dedicated cluster (see above).

## ADF

A bundle covers Databricks only. ADF has its own CI/CD:

1. **Git integration** in ADF Studio: every pipeline, dataset, linked service and trigger is saved as JSON in a
   branch of the repository (instead of the manual export to `adf/` used here).
2. **Publish** creates ARM templates of the factory (`adf_publish` branch, or the npm build package in CI).
3. A release pipeline deploys the ARM template to the next environment's factory (dev ADF → prod ADF), with
   parameters for what differs (storage account, Databricks workspace, Key Vault). Triggers are stopped before the
   deploy and started after it.

Here the ADF JSON is exported by hand into `adf/` (datasets and the storage linked service are not exported yet);
Git integration was deferred to keep the setup simple.

## What would be added next

1. When a workspace with credits exists: `databricks bundle validate -t dev`, `deploy -t dev`, `run -t dev gold`;
   then bind the five Jobs and deploy to prod; run `pl_daily_master` once to confirm ADF still starts them.
2. Then the CD workflow above (with the service principal) and `databricks bundle validate` in CI.
3. With more than one developer: branch protection on `main` with the required CI check.
4. ADF Git integration instead of the manual export.
