# Databricks Asset Bundle schema

`databricks_bundle_schema.json` is the official JSON schema of the bundle configuration, generated offline with the
Databricks CLI:

```bash
databricks bundle schema > tests/bundle/databricks_bundle_schema.json
```

Generated with **Databricks CLI v1.28.0**. `tests/test_bundle.py` checks `databricks.yml` and `resources/jobs/*.yml`
against it, so CI checks the bundle syntax without the CLI or a workspace. Generate it again after a CLI upgrade.
