"""
Checks that tie the Terraform code (terraform/) to the rest of the project. Terraform itself checks its syntax
(`terraform validate`, GitHub workflow terraform.yml); these tests check the agreements between the two tools.
"""

import re

import yaml

from notebook_utils import PROJECT_ROOT

TERRAFORM = PROJECT_ROOT / "terraform"


def terraform_text() -> str:
    return "\n".join(path.read_text() for path in sorted(TERRAFORM.glob("*.tf")))


def tfvars(environment: str) -> dict:
    pairs = re.findall(r'^(\w+)\s*=\s*"([^"]*)"', (TERRAFORM / "envs" / f"{environment}.tfvars").read_text(), re.M)
    return dict(pairs)


def test_the_bundle_finds_the_cluster_terraform_creates():
    lookup = yaml.safe_load((PROJECT_ROOT / "databricks.yml").read_text())["variables"]["cluster_id"]["lookup"]
    assert re.search(rf'cluster_name\s*=\s*"{re.escape(lookup["cluster"])}"', terraform_text())


def test_the_secret_scope_is_the_one_the_notebooks_read():
    config = (PROJECT_ROOT / "notebooks" / "00_config.py").read_text()
    scope = re.search(r'resource "databricks_secret_scope" "\w+" \{\s*name\s*=\s*"([^"]+)"', terraform_text()).group(1)
    assert f'"{scope}"' in config


def test_the_key_vault_secret_names_are_the_ones_the_notebooks_read():
    config = (PROJECT_ROOT / "notebooks" / "00_config.py").read_text()
    names = re.findall(r'resource "azurerm_key_vault_secret" "\w+" \{\s*name\s*=\s*"([^"]+)"', terraform_text())
    assert names and all(f'"{name}"' in config for name in names)
    assert '"client-secret"' in config  # set by hand, never by Terraform


def test_every_medallion_container_is_created():
    containers = re.search(r'toset\(\[([^\]]+)\]\)', (TERRAFORM / "storage.tf").read_text()).group(1)
    assert re.findall(r'"(\w+)"', containers) == ["landing", "bronze", "silver", "gold"]


def resource_blocks() -> dict:
    """{(type, name): text of the block} of every resource, cut at the next top-level block."""
    blocks = re.split(r'\n(?=resource |data |output |variable |locals |provider |terraform )', "\n" + terraform_text())
    found = {}
    for block in blocks:
        header = re.match(r'resource "(\w+)" "(\w+)"', block.strip())
        if header:
            found[header.groups()] = block
    return found


TAGGABLE = ("azurerm_resource_group", "azurerm_storage_account", "azurerm_key_vault", "azurerm_data_factory",
            "azurerm_databricks_workspace")


def test_every_taggable_resource_gets_the_tags_with_the_end_date():
    assert re.search(r"EndDate\s*=\s*var\.end_date", (TERRAFORM / "main.tf").read_text())
    taggable = {key: block for key, block in resource_blocks().items() if key[0] in TAGGABLE}
    assert len(taggable) == len(TAGGABLE)
    for key, block in taggable.items():
        assert re.search(r"\btags\s*=\s*local\.tags", block), key


def test_environments_differ_only_in_the_environment_name():
    dev, prod = tfvars("dev"), tfvars("prod")
    assert (dev["environment"], prod["environment"]) == ("dev", "prod")
    assert {k: v for k, v in dev.items() if k != "environment"} == {k: v for k, v in prod.items() if k != "environment"}


def test_no_secret_value_in_the_terraform_code():
    secret_names = re.findall(r'resource "azurerm_key_vault_secret" "\w+" \{\s*name\s*=\s*"([^"]+)"', terraform_text())
    assert "client-secret" not in secret_names  # would end up in the state file
    text = terraform_text() + "".join(p.read_text() for p in (TERRAFORM / "envs").glob("*.tfvars"))
    assert not re.search(r"(?im)^\s*(\w*secret\w*|\w*password\w*|access_key)\s*=", text)
