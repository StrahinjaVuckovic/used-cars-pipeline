# CI/CD: branches, environments, automated tests and deployment

How code changes of this project are checked and delivered to Databricks: what exists now, and how the same
project would be run by a team with the usual standards. Written after the mentor's request (2026-12) to look at
CI/CD, branching, environments and Databricks Asset Bundles (DAB).

## Summary

| Part | Status |
|---|---|
| Automated tests (CI) | **Done:** GitHub Actions runs the fast test set on every push to `main` and on pull requests |
| Databricks Asset Bundle (`databricks.yml`, dev/prod targets) | **Planned next step**; the Job definitions in `orchestration/` already use the bundle format |
| Automated deployment (CD) | **Described only:** needs a Databricks workspace with credits and a service principal secret in GitHub |
| Branches and pull requests | **Described only:** not introduced, see [Branches](#branches) |
| ADF | Changed in ADF Studio, JSON exported by hand to `adf/` |

## How it works now

```
developer (local)            GitHub                         Databricks / ADF
-----------------            ------                         ----------------
change code
run pytest locally  ──push──► main ──► GitHub Actions:      Git folder: Pull main (by hand)
(whole suite, with data/)              pytest (fast set)    Jobs: created in the UI, YAML copy in orchestration/
                                       ✓ / ✗ on the commit  ADF: changed in ADF Studio, JSON copy in adf/
```

- **Source of truth for code** is GitHub (`main`). Databricks only pulls it (Git folder); code is never edited or
  committed from Databricks.
- **CI** (`.github/workflows/tests.yml`): on every push to `main`, on pull requests and by hand. Ubuntu, Java 17,
  Python 3.14, the pinned packages from `requirements.txt`, `python -m pytest`. No secrets; it does not touch Azure or
  Databricks. The source files in `data/` are not in the repository, so the tests that need them are skipped in CI
  (258 passed, 46 skipped, ~6 minutes); the whole suite with the data runs locally before a commit.
- **Jobs and ADF pipelines** are created by hand in the UIs. The YAML in `orchestration/` and the JSON in `adf/` are
  copies (documentation), not what creates the resources.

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
| DAB mode | `mode: development`: resource names get a prefix (`[dev <user>] gold`), runs are paused, files in the user's folder | `mode: production`: real names, files in a shared folder, permissions |
| Data | `dev_mode = true`: samples, `*_dev` tables | `dev_mode = false`: full data |
| Start | by hand | ADF `pl_daily_master`, daily at 02:00 |
| Permissions | the developer | the service principal runs the Jobs; developers can view |

In a real setup each environment would also have its own storage (or at least its own containers or schemas) and
ideally its own workspace, so a dev run can never overwrite production tables. In this project there is one
workspace and one storage account; the `*_dev` tables are the separation.

## Databricks Asset Bundles

A bundle describes Databricks resources (Jobs, their tasks, parameters, cluster, permissions) as YAML in the
repository and deploys them with the Databricks CLI, which calls the Databricks REST API:

```
databricks.yml                 # the bundle: name, include, variables, targets (dev, prod)
resources/jobs/*.yml           # one file per Job (today: orchestration/databricks_job_*.yml)
notebooks/                     # the code the Jobs run, uploaded by the deploy
```

```yaml
# databricks.yml (outline)
bundle:
  name: used_cars_pipeline

include:
  - resources/jobs/*.yml

variables:
  dev_mode:
    default: "true"

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://adb-<workspace-id>.azuredatabricks.net
  prod:
    mode: production
    workspace:
      host: https://adb-<workspace-id>.azuredatabricks.net
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    variables:
      dev_mode: "false"
    run_as:
      service_principal_name: <application id of sp-used-cars-pipeline>
    permissions:
      - level: CAN_VIEW
        group_name: users
```

Commands:

```bash
databricks auth login --host https://adb-<workspace-id>.azuredatabricks.net   # U2M: the developer logs in in the browser
databricks bundle validate -t dev      # checks the YAML and the paths
databricks bundle deploy -t dev        # creates or updates the Jobs and uploads the notebooks
databricks bundle run -t dev gold      # starts a Job
databricks bundle deploy -t prod       # production (normally only from CD)
```

The deploy is incremental: `.databricks/` (gitignored) keeps a snapshot of the last deploy and only changed files are
uploaded.

**What changes compared with today:** the Jobs stop being made by hand in the UI. The YAML in the repository becomes
the source of truth; a deleted or changed Job is restored by one deploy; dev and prod are the same definition with
different settings. The Job files in `orchestration/` were exported from the UI ("View as code") and already use the
bundle format (`resources: jobs: ...`, notebook paths relative to the file), so they move to `resources/jobs/`
almost unchanged; the fixed cluster id and `dev_mode` default become variables per target.

The Databricks Git folder is then no longer needed for running the Jobs: the deploy uploads the notebooks.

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
- The Jobs in `prod` run as the service principal (`run_as`), so they do not stop working when a person leaves.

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

1. The bundle: `databricks.yml` with `dev`/`prod`, the Jobs moved from `orchestration/` to `resources/jobs/`, and a
   pytest test that checks it (every notebook path exists, task dependencies point to existing tasks), so CI checks
   the bundle without a workspace.
2. When a workspace with credits exists: `databricks bundle validate` and `deploy -t dev`, then the CD workflow with
   the service principal.
3. With more than one developer: branch protection on `main` with the required CI check.
4. ADF Git integration instead of the manual export.
