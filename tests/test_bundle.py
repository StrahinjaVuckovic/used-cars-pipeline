"""
Checks of the Databricks Asset Bundle (databricks.yml + resources/jobs/*.yml) without a Databricks workspace:
the official JSON schema of the bundle (generated with `databricks bundle schema`, CLI version in
tests/bundle/README.md) and the project rules (notebook paths, task graph, parameters, variables, ADF calls).
What only a workspace can check (the cluster exists, the login works) is left to `databricks bundle validate`.
"""

import json
import re
from functools import lru_cache
from pathlib import Path

import pytest
import yaml
from jsonschema import Draft202012Validator, exceptions

from notebook_utils import PROJECT_ROOT

BUNDLE_FILE = PROJECT_ROOT / "databricks.yml"
SCHEMA_FILE = PROJECT_ROOT / "tests" / "bundle" / "databricks_bundle_schema.json"
ADF_MASTER = PROJECT_ROOT / "adf" / "pipeline" / "pl_daily_master.json"
NOTEBOOK_HEADER = "# Databricks notebook source"
VARIABLE = re.compile(r"\$\{var\.([a-zA-Z0-9_]+)\}")
WIDGET = re.compile(r"widgets\.(?:text|dropdown|combobox|multiselect)\(\s*[\"']([a-zA-Z0-9_]+)[\"']")


def load_yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text())


def job_files() -> list:
    bundle = load_yaml(BUNDLE_FILE)
    return sorted(path for pattern in bundle["include"] for path in PROJECT_ROOT.glob(pattern))


def jobs() -> dict:
    """{job key: (job definition, path of its file)} from every included file."""
    found = {}
    for path in job_files():
        for key, job in load_yaml(path)["resources"]["jobs"].items():
            assert key not in found, f"job {key} defined twice"
            found[key] = (job, path)
    return found


def python_pattern(pattern: str) -> str:
    """The schema uses \\p{L} / \\p{N} (Unicode classes), which Python's re does not know; ASCII is enough here."""
    out, in_class, i = [], False, 0
    while i < len(pattern):
        if pattern.startswith(("\\p{L}", "\\p{N}"), i):
            ascii_class = "a-zA-Z" if pattern[i + 3] == "L" else "0-9"
            out.append(ascii_class if in_class else f"[{ascii_class}]")
            i += 5
            continue
        char = pattern[i]
        if char == "\\":
            out.append(pattern[i:i + 2])
            i += 2
            continue
        if char == "[":
            in_class = True
        elif char == "]":
            in_class = False
        out.append(char)
        i += 1
    return "".join(out)


def translate_patterns(node):
    if isinstance(node, dict):
        return {key: python_pattern(value) if key == "pattern" and isinstance(value, str) else translate_patterns(value)
                for key, value in node.items()}
    if isinstance(node, list):
        return [translate_patterns(value) for value in node]
    return node


@lru_cache(maxsize=1)
def schema_validator() -> Draft202012Validator:
    return Draft202012Validator(translate_patterns(json.loads(SCHEMA_FILE.read_text())))


def schema_errors(config: dict) -> list:
    return [f"{'/'.join(map(str, error.absolute_path)) or '<root>'}: {error.message}"
            for error in schema_validator().iter_errors(config)]


def notebook_file(job_file: Path, notebook_path: str) -> Path:
    return (job_file.parent / notebook_path).resolve().with_suffix(".py")


def notebook_widgets(path: Path) -> set:
    return set(WIDGET.findall(path.read_text()))


# ---------- the official schema ----------

@pytest.mark.parametrize("path", [BUNDLE_FILE, *job_files()], ids=lambda p: p.name)
def test_bundle_files_match_the_official_schema(path):
    assert schema_errors(load_yaml(path)) == []


def test_the_schema_check_catches_a_wrong_key():
    job, path = jobs()["gold"]
    broken = {"resources": {"jobs": {"gold": {**job, "tasks": [{"task_key": "x", "notebook_task": {"notebook_pth": "a"}}]}}}}
    errors = schema_errors(broken)
    assert any("notebook_pth" in error for error in errors), errors


def test_python_pattern_keeps_the_meaning_of_the_unicode_classes():
    pattern = re.compile(python_pattern(r"^\$\{(var(\._*\p{L}+([-_]*[\p{L}\p{N}]+)*)+)\}$"))
    assert pattern.match("${var.cluster_id}") and pattern.match("${var.dev_mode2}")
    assert not pattern.match("${var.}") and not pattern.match("${var.a b}")


# ---------- databricks.yml ----------

def test_targets_dev_and_prod():
    bundle = load_yaml(BUNDLE_FILE)
    targets = bundle["targets"]
    assert set(targets) == {"dev", "prod"}
    assert targets["dev"]["mode"] == "development" and targets["dev"]["default"] is True
    assert targets["prod"]["mode"] == "production"
    assert targets["dev"]["variables"]["dev_mode"] == "true"
    assert targets["prod"]["variables"]["dev_mode"] == "false"
    assert bundle["variables"]["cluster_id"]["lookup"] == {"cluster": "used-cars-cluster"}
    assert "host" not in bundle.get("workspace", {}) and all("host" not in t.get("workspace", {}) for t in targets.values())


def test_the_alert_address_is_a_variable_given_at_deploy_time():
    bundle = load_yaml(BUNDLE_FILE)
    assert "default" not in bundle["variables"]["alert_email"]
    assert "alert_email" not in bundle["targets"]["prod"].get("variables", {})
    prod_jobs = bundle["targets"]["prod"]["resources"]["jobs"]
    assert prod_jobs["silver_dq"]["email_notifications"]["on_failure"] == ["${var.alert_email}"]
    assert set(prod_jobs) <= set(jobs())


def test_include_finds_the_five_jobs():
    assert sorted(jobs()) == ["gold", "silver_dq", "silver_exchange_rates", "silver_service_events",
                              "silver_vehicle_listings"]


def test_every_variable_used_is_declared():
    declared = set(load_yaml(BUNDLE_FILE)["variables"])
    used = set(VARIABLE.findall(BUNDLE_FILE.read_text()))
    for path in job_files():
        used |= set(VARIABLE.findall(path.read_text()))
    assert used <= declared, used - declared


def test_no_cluster_id_or_e_mail_address_in_the_bundle():
    for path in [BUNDLE_FILE, *job_files()]:
        text = path.read_text()
        assert not re.search(r"\d{4}-\d{6}-[a-z0-9]{8}", text), path.name
        assert not re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", text), path.name


# ---------- the Jobs ----------

@pytest.mark.parametrize("key", sorted(jobs()))
def test_job_tasks_point_to_notebooks_and_use_the_bundle_cluster(key):
    job, path = jobs()[key]
    assert job["name"] == key
    for task in job["tasks"]:
        notebook = notebook_file(path, task["notebook_task"]["notebook_path"])
        assert notebook.is_file(), f"{task['task_key']}: {notebook} does not exist"
        assert notebook.read_text().startswith(NOTEBOOK_HEADER), notebook.name
        assert task["existing_cluster_id"] == "${var.cluster_id}", task["task_key"]


@pytest.mark.parametrize("key", sorted(jobs()))
def test_job_task_graph_has_known_dependencies_and_no_cycle(key):
    job, _ = jobs()[key]
    needs = {task["task_key"]: [d["task_key"] for d in task.get("depends_on", [])] for task in job["tasks"]}
    assert len(needs) == len(job["tasks"]), "duplicate task_key"
    for task, deps in needs.items():
        assert set(deps) <= set(needs), f"{task} depends on an unknown task: {set(deps) - set(needs)}"
    done = set()
    while len(done) < len(needs):
        ready = {task for task, deps in needs.items() if task not in done and set(deps) <= done}
        assert ready, f"cycle among {set(needs) - done}"
        done |= ready


@pytest.mark.parametrize("key", sorted(jobs()))
def test_job_parameters_are_read_by_its_notebooks(key):
    job, path = jobs()[key]
    parameters = {p["name"]: p["default"] for p in job["parameters"]}
    assert parameters["dev_mode"] == "${var.dev_mode}"
    assert parameters["ingestion_date"] == "latest"
    widgets = set().union(*(notebook_widgets(notebook_file(path, t["notebook_task"]["notebook_path"]))
                            for t in job["tasks"]))
    assert set(parameters) <= widgets, f"parameters no notebook reads: {set(parameters) - widgets}"


def test_bundle_jobs_are_the_jobs_the_adf_master_starts():
    activities = [a for a in json.loads(ADF_MASTER.read_text())["properties"]["activities"] if a["type"] == "DatabricksJob"]
    assert sorted(a["name"] for a in activities) == sorted(jobs())
    for activity in activities:
        job, _ = jobs()[activity["name"]]
        passed = set(activity["typeProperties"]["jobParameters"])
        assert passed <= {p["name"] for p in job["parameters"]}, activity["name"]
