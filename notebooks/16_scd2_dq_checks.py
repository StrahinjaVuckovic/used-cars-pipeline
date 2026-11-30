# Databricks notebook source
# MAGIC %md
# MAGIC # 16 – Data quality checks of the incremental file load and the CDC demo
# MAGIC
# MAGIC The last step of every run of the two demo flows (documentation/incremental_load.md, documentation/cdc.md).
# MAGIC It evaluates table-level rules on Silver and Gold with the same engine as the main pipeline
# MAGIC (`utils/dq_checks`, `06_silver_dq_checks`) and appends every result to `silver/dq_results`, the same table
# MAGIC format. The rows carry the `run_id` of the run, which is also the key of the run log
# MAGIC (`bronze/_control/pipeline_run_log`): a FAILED run in the log points to the rule that failed here.
# MAGIC
# MAGIC Rules (all errors; the metric is the number of broken rows, expected `<= 0`):
# MAGIC - Silver history: duplicate version keys, vehicles with several current versions, inconsistent or
# MAGIC   overlapping validity periods;
# MAGIC - Gold: active vehicles in `dim_vehicle` == current Silver versions, `fact_listing_history` rows == Silver
# MAGIC   versions, fact rows without a vehicle in the dimension;
# MAGIC - incremental load only: both watermarks on the same day, Bronze days == source days, current Silver state ==
# MAGIC   the latest record of every listing in the source.
# MAGIC
# MAGIC The results are stored first; when an error rule failed, the notebook then stops the run.
# MAGIC
# MAGIC **Widgets:** `pipeline` (`incremental` | `cdc`), `run_id` (empty = a new one), `threshold_overrides` (JSON
# MAGIC `{rule_name: threshold}` for negative tests), `dev_mode`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %run ./utils/silver_transformations

# COMMAND ----------

# MAGIC %run ./utils/vehicle_listings_cleaning

# COMMAND ----------

# MAGIC %run ./utils/gold_helpers

# COMMAND ----------

# MAGIC %run ./utils/scd2_helpers

# COMMAND ----------

# MAGIC %run ./utils/cdc_helpers

# COMMAND ----------

# MAGIC %run ./utils/incremental_helpers

# COMMAND ----------

# MAGIC %run ./utils/dq_checks

# COMMAND ----------

import datetime
import json
import uuid

dbutils.widgets.dropdown("pipeline", "incremental", ["incremental", "cdc"])
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("threshold_overrides", "{}")
dbutils.widgets.dropdown("dev_mode", "true", ["true", "false"])
PIPELINE = dbutils.widgets.get("pipeline")
RUN_ID = dbutils.widgets.get("run_id").strip() or str(uuid.uuid4())
THRESHOLD_OVERRIDES = json.loads(dbutils.widgets.get("threshold_overrides") or "{}")
DEV_MODE = dbutils.widgets.get("dev_mode") == "true"

SILVER_TABLE_PATH = cdc_silver_path(DEV_MODE) if PIPELINE == "cdc" else history_silver_path(DEV_MODE)
GOLD_PATH_OF = cdc_gold_path if PIPELINE == "cdc" else incremental_gold_path
SILVER_TABLE = SILVER_TABLE_PATH.rsplit("/", 1)[-1]
RESULTS_PATH = f"{SILVER_PATH}/dq_results{'_dev' if DEV_MODE else ''}"

log = get_logger("16_scd2_dq_checks")
log.info(f"pipeline={PIPELINE}, run_id={RUN_ID}, dev_mode={DEV_MODE}, overrides={THRESHOLD_OVERRIDES}")

# COMMAND ----------

# MAGIC %md ## Metrics and rules

# COMMAND ----------

history_df = read_required_table(SILVER_TABLE_PATH, "the Silver notebook").cache()
dim_df = read_required_table(GOLD_PATH_OF("dim_vehicle", DEV_MODE), "the Gold notebook")
fact_df = read_required_table(GOLD_PATH_OF("fact_listing_history", DEV_MODE), "the Gold notebook")

violations = scd2_violations(history_df)
silver_versions = history_df.count()
silver_current = history_df.filter("is_current").count()


def broken(rule: str):
    return lambda: violations[rule]


rules = [
    dq_rule(SILVER_TABLE, "duplicate_version_keys", "error", "Every Silver version has its own key",
            broken("duplicate_version_keys"), "<=", 0),
    dq_rule(SILVER_TABLE, "several_current_versions", "error", "At most one current version per listing",
            broken("several_current_versions"), "<=", 0),
    dq_rule(SILVER_TABLE, "inconsistent_periods", "error", "is_current <=> valid_to is null, valid_to >= valid_from",
            broken("inconsistent_periods"), "<=", 0),
    dq_rule(SILVER_TABLE, "overlapping_periods", "error", "The versions of a listing do not overlap",
            broken("overlapping_periods"), "<=", 0),
    dq_rule("dim_vehicle", "active_vehicles_vs_silver_current", "error",
            "Active vehicles in Gold == current Silver versions",
            lambda: abs(dim_df.filter("vehicle_key <> -1 AND is_active").count() - silver_current), "<=", 0),
    dq_rule("fact_listing_history", "fact_rows_vs_silver_versions", "error",
            "One fact row per Silver version",
            lambda: abs(fact_df.count() - silver_versions), "<=", 0),
    dq_rule("fact_listing_history", "facts_without_vehicle", "error", "Every fact row has a vehicle in dim_vehicle",
            lambda: fact_df.join(dim_df.select("vehicle_key"), "vehicle_key", "left_anti").count(), "<=", 0),
]

if PIPELINE == "incremental":
    def source_days() -> set:
        source = read_records(source_path())
        return {r.updated_at for r in source.select("updated_at").distinct().collect()}

    def current_state_difference() -> int:
        lookup = read_delta_table(brand_lookup_path(DEV_MODE)).select("model_normalized", "manufacturer")
        expected, _ = expected_from_source(read_records(source_path()), lookup)
        current = history_df.filter("is_current").select("vehicle_id", "row_hash")
        return expected.exceptAll(current).count() + current.exceptAll(expected).count()

    rules += [
        dq_rule("watermarks", "watermarks_on_the_same_day", "error",
                "original_to_source and source_to_bronze point to the same day",
                lambda: 0 if read_watermark(ORIGINAL_TO_SOURCE) == read_watermark(SOURCE_TO_BRONZE) else 1, "<=", 0),
        dq_rule(INCREMENTAL_BRONZE_FOLDER, "bronze_days_vs_source_days", "error",
                "Bronze holds exactly the days of the source",
                lambda: len(source_days() ^ set(list_ingestion_dates(INCREMENTAL_BRONZE_FOLDER))), "<=", 0),
        dq_rule(SILVER_TABLE, "current_state_vs_source", "error",
                "Current Silver state == the latest record of every listing in the source",
                current_state_difference, "<=", 0),
    ]

# COMMAND ----------

# MAGIC %md ## Evaluate, store, and stop the run on a failed error rule

# COMMAND ----------

results = evaluate_rules(rules, THRESHOLD_OVERRIDES)
latest_day = history_df.agg(F.max("ingestion_date")).first()[0] or datetime.date.today()
append_delta_table(
    results_dataframe(results, RUN_ID, datetime.datetime.now(datetime.timezone.utc), latest_day), RESULTS_PATH
)
failed_errors = failed_rules(results, "error")
dq_rules_count, dq_failed_count = len(results), len(failed_errors)
for result in results:
    (log.info if result["status"] == "PASS" else log.warning)(f"{result['status']} {result['message']}")
log.info(f"{dq_rules_count} rules, {dq_failed_count} failed; results appended to {RESULTS_PATH} (run_id {RUN_ID})")
_ = history_df.unpersist()

assert not failed_errors, failed_errors_message(results)
