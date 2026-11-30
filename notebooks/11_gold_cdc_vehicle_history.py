# Databricks notebook source
# MAGIC %md
# MAGIC # 11 – Gold: dim_vehicle and fact_listing_history (CDC demo)
# MAGIC
# MAGIC Builds the Gold tables of the CDC demo (documentation/cdc.md) from the Silver history
# MAGIC `silver/vehicle_listings_cdc`, as a full rebuild under `gold/cdc/` (`write_scd2_gold` in `utils/scd2_helpers`,
# MAGIC shared with the incremental file load):
# MAGIC - `dim_vehicle`: one row per vehicle with its latest state and the same business-ready attributes as the main
# MAGIC   `07_gold_dim_vehicle`, plus `is_active` (false for a sold vehicle; the current state is `WHERE is_active`);
# MAGIC - `fact_listing_history`: one row per Silver version with price, odometer and `price_change`.
# MAGIC
# MAGIC **Widgets:** `dev_mode` (`true` reads `vehicle_listings_cdc_dev` and writes the `_dev` tables).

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

dbutils.widgets.dropdown("dev_mode", "true", ["true", "false"])
DEV_MODE = dbutils.widgets.get("dev_mode") == "true"

log = get_logger("11_gold_cdc_vehicle_history")
log.info(f"dev_mode={DEV_MODE}")

# COMMAND ----------

versions_df = read_required_table(cdc_silver_path(DEV_MODE), "10_silver_listing_changes").cache()
gold = write_scd2_gold(versions_df, cdc_gold_path, DEV_MODE, log)
dim_df, fact_df = gold["dim_df"], gold["fact_df"]
vehicles = gold["active"]

# COMMAND ----------

# MAGIC %md ## Report

# COMMAND ----------

# Current vehicles per manufacturer (top 10).
display(dim_df.groupBy("manufacturer").count().orderBy(F.desc("count")).limit(10))

# COMMAND ----------

for cached in (versions_df, dim_df, fact_df):
    _ = cached.unpersist()
