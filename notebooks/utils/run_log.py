# Databricks notebook source
# MAGIC %md
# MAGIC # Run log helpers – one row per pipeline run (incremental file load and CDC demo)
# MAGIC
# MAGIC Run after `00_config`, `utils/silver_transformations`, `utils/vehicle_listings_cleaning`, `utils/gold_helpers`,
# MAGIC `utils/scd2_helpers`, `utils/cdc_helpers` and `utils/incremental_helpers`.
# MAGIC
# MAGIC The Delta table `bronze/_control/pipeline_run_log` (append) gets one row per run (mentor, 2026-11-27): when it
# MAGIC ran, how it ended (`SUCCEEDED` / `FAILED` / `NOTHING_TO_DO`), which step failed and why, and how many records
# MAGIC are in every layer after the run (source, Bronze, Silver, Gold). `run_id` is also written to `silver/dq_results`
# MAGIC by `16_scd2_dq_checks`, so a FAILED run in the log leads to the data quality rule that failed.
# MAGIC
# MAGIC Locally the runner (`cdc/local_pipeline.run_pipeline_logged`) writes the row after the steps, also when a step
# MAGIC fails. On Databricks the same row would come from a last Job task with "Run if: All done" that reads the task
# MAGIC states of the run (documentation/incremental_load.md).

# COMMAND ----------

RUN_LOG_SCHEMA = (
    "run_id STRING, pipeline STRING, started_at TIMESTAMP, finished_at TIMESTAMP, duration_seconds DOUBLE, "
    "status STRING, failed_step STRING, error_message STRING, "
    "processed_day STRING, changes_read BIGINT, watermark_before STRING, watermark_after STRING, "
    "source_records BIGINT, bronze_new_records BIGINT, bronze_total_records BIGINT, "
    "silver_versions BIGINT, silver_current BIGINT, new_versions BIGINT, closed_versions BIGINT, "
    "gold_dim_rows BIGINT, gold_active_vehicles BIGINT, gold_fact_rows BIGINT, dq_rules BIGINT, dq_failed BIGINT"
)
RUN_LOG_COLUMNS = [c.split()[0] for c in RUN_LOG_SCHEMA.split(", ")]
RUN_STATUSES = ("SUCCEEDED", "FAILED", "NOTHING_TO_DO")
ERROR_MESSAGE_MAX_LENGTH = 1000


def run_log_path() -> str:
    return f"{BRONZE_PATH}/_control/pipeline_run_log"


def count_or_none(count_function):
    """A count for the log, or None when the table does not exist yet (e.g. a run that failed early)."""
    try:
        return int(count_function())
    except Exception:  # noqa: BLE001 – a missing table must not hide the run that is being logged
        return None


def layer_counts(pipeline: str, dev_mode: bool = False) -> dict:
    """How many records every layer holds after a run."""
    if pipeline == "incremental":
        silver_path, gold_path_of = history_silver_path(dev_mode), incremental_gold_path
        source = lambda: read_records(source_path()).count()  # noqa: E731
        bronze = lambda: read_records(f"{BRONZE_PATH}/{INCREMENTAL_BRONZE_FOLDER}").count()  # noqa: E731
    else:
        silver_path, gold_path_of = cdc_silver_path(dev_mode), cdc_gold_path
        source = lambda: None  # noqa: E731 – the source is the PostgreSQL table; the runner passes its count
        bronze = lambda: spark.read.json(f"{BRONZE_PATH}/{CHANGES_FOLDER}").count()  # noqa: E731
    silver = lambda: read_delta_table(silver_path)  # noqa: E731
    dim = lambda: read_delta_table(gold_path_of("dim_vehicle", dev_mode)).filter(F.col("vehicle_key") != UNKNOWN_KEY)  # noqa: E731
    return {
        "source_records": count_or_none(source),
        "bronze_total_records": count_or_none(bronze),
        "silver_versions": count_or_none(lambda: silver().count()),
        "silver_current": count_or_none(lambda: silver().filter("is_current").count()),
        "gold_dim_rows": count_or_none(lambda: dim().count()),
        "gold_active_vehicles": count_or_none(lambda: dim().filter("is_active").count()),
        "gold_fact_rows": count_or_none(lambda: read_delta_table(gold_path_of("fact_listing_history", dev_mode)).count()),
    }


def dq_counts(run_id: str, dev_mode: bool = False) -> dict:
    """Rules evaluated and rules failed in silver/dq_results for this run (null when the DQ step did not run)."""
    def results():
        return read_delta_table(f"{SILVER_PATH}/dq_results{'_dev' if dev_mode else ''}").filter(F.col("run_id") == run_id)
    rules = count_or_none(lambda: results().count())
    if not rules:
        return {"dq_rules": None, "dq_failed": None}
    return {"dq_rules": rules, "dq_failed": count_or_none(lambda: results().filter("status = 'FAIL'").count())}


def append_run_log(row: dict) -> None:
    """Append one run (missing fields are null)."""
    assert row["status"] in RUN_STATUSES, f"Unknown run status {row['status']}"
    if row.get("error_message"):
        row = {**row, "error_message": row["error_message"][:ERROR_MESSAGE_MAX_LENGTH]}
    df = spark.createDataFrame([tuple(row.get(c) for c in RUN_LOG_COLUMNS)], RUN_LOG_SCHEMA)
    append_delta_table(df, run_log_path())


def read_run_log() -> DataFrame:
    return read_delta_table(run_log_path())
