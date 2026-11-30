# Databricks notebook source
# MAGIC %md
# MAGIC # 15 – Gold: dim_vehicle and fact_listing_history (incremental load)
# MAGIC
# MAGIC Builds the Gold tables of the incremental file load (documentation/incremental_load.md) from the Silver history
# MAGIC `silver/vehicle_listings_history`, as a full rebuild (`write_scd2_gold` in `utils/scd2_helpers`, shared with the
# MAGIC CDC demo):
# MAGIC - `gold/incremental/dim_vehicle`: one row per vehicle with its latest state and the same business-ready
# MAGIC   attributes as the main `07_gold_dim_vehicle`, plus `is_active`;
# MAGIC - `gold/incremental/fact_listing_history`: one row per Silver version with price, odometer and `price_change`.
# MAGIC
# MAGIC **Widgets:** `dev_mode` (`true` reads `vehicle_listings_history_dev` and writes the `_dev` tables).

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

# MAGIC %run ./utils/incremental_helpers

# COMMAND ----------

dbutils.widgets.dropdown("dev_mode", "true", ["true", "false"])
DEV_MODE = dbutils.widgets.get("dev_mode") == "true"

log = get_logger("15_gold_incremental_dim_vehicle")
log.info(f"dev_mode={DEV_MODE}")

# COMMAND ----------

versions_df = read_required_table(history_silver_path(DEV_MODE), "14_silver_listings_history").cache()
gold = write_scd2_gold(versions_df, incremental_gold_path, DEV_MODE, log)
dim_df, fact_df = gold["dim_df"], gold["fact_df"]
vehicles = gold["active"]

# COMMAND ----------

# Current vehicles per manufacturer (top 10).
display(dim_df.groupBy("manufacturer").count().orderBy(F.desc("count")).limit(10))

# COMMAND ----------

for cached in (versions_df, dim_df, fact_df):
    _ = cached.unpersist()
