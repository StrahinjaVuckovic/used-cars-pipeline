# Databricks notebook source
# MAGIC %md
# MAGIC # SCD Type 2 helpers – shared by the CDC demo and the incremental file load
# MAGIC
# MAGIC Run after `00_config`, `utils/silver_transformations`, `utils/vehicle_listings_cleaning` and
# MAGIC `utils/gold_helpers`. Used by `10_silver_listing_changes` / `11_gold_cdc_vehicle_history` (changes read from the
# MAGIC log of a database, documentation/cdc.md) and `14_silver_listings_history` / `15_gold_incremental_dim_vehicle`
# MAGIC (changes read from a growing source file with a watermark, documentation/incremental_load.md).
# MAGIC
# MAGIC **Silver:** one table with every version of every listing – the Silver listing columns plus:
# MAGIC - `version_key`: one version, `xxhash64(vehicle_id, change_seq, change_op)`;
# MAGIC - `row_hash`: hash of the cleaned business columns; a new version only when it changes;
# MAGIC - `change_op`: R (snapshot) / I (new) / U (changed) of the change that opened the version;
# MAGIC - `change_seq`: order of the change in the source (WAL position for CDC, record number in the original file
# MAGIC   for the incremental load); `valid_to_seq`: the change that closed the version;
# MAGIC - `valid_from` / `valid_to` / `is_current`: the validity period; the current state is `WHERE is_current`.
# MAGIC
# MAGIC **Gold** (mentor's decisions, 2026-11-25 and 2026-11-27):
# MAGIC - `dim_vehicle`: one row per vehicle with its latest known state (SCD Type 1), the same business-ready
# MAGIC   attributes as the main `dim_vehicle`, plus `is_active` (exists in the source now);
# MAGIC - `fact_listing_history`: one row per Silver version (price, odometer, `price_change`) – the history of the
# MAGIC   measures, linked to the dimension by `vehicle_key`.

# COMMAND ----------

from pyspark.sql import Window

SNAPSHOT_OP = "R"
INSERT_OP = "I"
UPDATE_OP = "U"
DELETE_OP = "D"

SCD2_LINEAGE_COLUMNS = ["ingestion_date", "source_file_path", "silver_processed_at"]
# Columns whose change makes a new Silver version: the cleaned listing without lineage and DQ summary.
SCD2_BUSINESS_COLUMNS = [
    c for c in VEHICLE_LISTINGS_COLUMNS if c not in SCD2_LINEAGE_COLUMNS + ["dq_issues", "is_valid"]
]
SCD2_TRACKING_COLUMNS = [
    "row_hash", "change_op", "change_seq", "valid_from", "valid_to", "valid_to_seq", "is_current",
]
SCD2_SILVER_COLUMNS = ["version_key", *VEHICLE_LISTINGS_COLUMNS, *SCD2_TRACKING_COLUMNS]
# Columns a cleaned change must have before build_versions.
SCD2_CHANGE_COLUMNS = [*VEHICLE_LISTINGS_COLUMNS, "row_hash", "change_op", "change_seq", "event_ts"]


def content_hash(columns: list) -> Column:
    """SHA-256 of the columns as JSON (a null in one column never looks like a value in another)."""
    return F.sha2(F.to_json(F.struct(*columns)), 256)


# COMMAND ----------

# MAGIC %md ## Silver: versions

# COMMAND ----------


def select_change_partitions(available: list, ingestion_date: str, watermark_date: str = None) -> list:
    """
    Bronze partitions to read: up to the requested date, and from the newest date already in the table
    (that partition is read again: new files may have been added to it after the last run).
    """
    if ingestion_date != "latest":
        assert ingestion_date in available, f"No partition {ingestion_date}. Available: {available}"
    return [
        d for d in available
        if (ingestion_date == "latest" or d <= ingestion_date) and (watermark_date is None or d >= watermark_date)
    ]


def read_table_snapshot(path: str) -> DataFrame:
    """
    The Delta table pinned to its current version. A run reads the table, then writes to it; a plain read is lazy
    and could be evaluated again after the write and see the new rows (e.g. every vehicle would look known).
    """
    version = spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 1").first().version
    return spark.read.format("delta").option("versionAsOf", version).load(path)


def applied_watermark(table_df: DataFrame):
    """
    The highest change already applied (None for an empty table): the newest change that opened a version or
    closed one (a DELETE). Snapshot rows do not count: in the CDC demo the first change after the snapshot can
    have the same WAL position as the snapshot.
    """
    return table_df.select(
        F.greatest(
            F.max(F.when(F.col("change_op") != SNAPSHOT_OP, F.col("change_seq"))), F.max("valid_to_seq")
        ).alias("watermark")
    ).first().watermark


def build_versions(changes_df: DataFrame, open_versions_df: DataFrame = None) -> DataFrame:
    """
    The Silver rows to write for one batch of cleaned changes (`SCD2_CHANGE_COLUMNS`): new versions, and the open
    versions of the table that these changes close (with `valid_to` set). Unchanged rows are not returned.

    Per vehicle, ordered by `change_seq` (snapshot rows first at the same position):
    - an R / I / U opens a version when it is the first known state, follows a DELETE, or changed a business
      column (`row_hash`); a change that only repeats the current values is skipped;
    - a D closes the open version;
    - `valid_to` of a version = the time of the next change that opened or closed a version.
    """
    keep = [*VEHICLE_LISTINGS_COLUMNS, "row_hash", "change_op", "change_seq"]
    events = changes_df.select(
        *keep, "event_ts", F.lit(None).cast("bigint").alias("version_key"), F.lit(1).alias("_origin")
    )
    if open_versions_df is not None:  # None on the first run (no table yet)
        existing = (
            open_versions_df.join(changes_df.select("vehicle_id").distinct(), "vehicle_id", "left_semi")
            .select(*keep, F.col("valid_from").alias("event_ts"), "version_key", F.lit(0).alias("_origin"))
        )
        events = existing.unionByName(events)
    order = Window.partitionBy("vehicle_id").orderBy(
        "change_seq", F.when(F.col("change_op") == SNAPSHOT_OP, 0).otherwise(1), "_origin"
    )
    previous_op = F.lag("change_op").over(order)
    opens_or_closes = (
        F.when(F.col("_origin") == 0, F.lit(True))  # a version that is already in the table
        .when(F.col("change_op") == DELETE_OP, previous_op.isNotNull() & (previous_op != DELETE_OP))
        .otherwise(
            previous_op.isNull() | (previous_op == DELETE_OP) | (F.col("row_hash") != F.lag("row_hash").over(order))
        )
    )
    boundaries = events.withColumn("_boundary", opens_or_closes).filter("_boundary")
    return (
        boundaries
        .withColumn("valid_to", F.lead("event_ts").over(order))
        .withColumn("valid_to_seq", F.lead("change_seq").over(order))
        .filter(F.col("change_op") != DELETE_OP)
        .filter((F.col("_origin") == 1) | F.col("valid_to").isNotNull())  # table rows only when closed now
        .withColumn("valid_from", F.col("event_ts"))
        .withColumn("is_current", F.col("valid_to").isNull())
        .withColumn("version_key", F.coalesce("version_key", F.xxhash64("vehicle_id", "change_seq", "change_op")))
        .select(*SCD2_SILVER_COLUMNS)
    )


def apply_versions(versions_df: DataFrame, path: str, table_exists: bool) -> tuple:
    """Write the versions (first run) or MERGE them on version_key; returns (inserted, closed)."""
    if table_exists:
        metrics = merge_delta_table(versions_df, path, ["version_key"])
        return metrics.get("numTargetRowsInserted", 0), metrics.get("numTargetRowsUpdated", 0)
    write_delta_table(versions_df, path, num_files=1)
    return versions_df.count(), 0


def scd2_violations(df: DataFrame) -> dict:
    """Number of rows that break each SCD2 rule of the Silver history (all 0 when the history is correct)."""
    order = Window.partitionBy("vehicle_id").orderBy("valid_from", "change_seq")
    return {
        "duplicate_version_keys": df.count() - df.select("version_key").distinct().count(),
        "several_current_versions": df.filter("is_current").groupBy("vehicle_id").count().filter("count > 1").count(),
        "inconsistent_periods": df.filter(
            (F.col("is_current") != F.col("valid_to").isNull()) | (F.col("valid_to") < F.col("valid_from"))
        ).count(),
        "overlapping_periods": (
            df.withColumn("_previous_current", F.lag("is_current").over(order))
            .withColumn("_previous_to", F.lag("valid_to").over(order))
            .filter(F.col("_previous_current") | (F.col("_previous_to") > F.col("valid_from")))
            .count()
        ),
    }


SCD2_VIOLATION_MESSAGES = {
    "duplicate_version_keys": "duplicate version_key values",
    "several_current_versions": "vehicles with more than one current version",
    "inconsistent_periods": "versions with an inconsistent validity period",
    "overlapping_periods": "versions overlap the previous version",
}


def check_scd2_versions(df: DataFrame, table_name: str) -> dict:
    """SCD2 rules of the Silver history; fails on the first broken rule. Returns a few counts for the log."""
    assert_columns(df, SCD2_SILVER_COLUMNS, table_name)
    for rule, broken in scd2_violations(df).items():
        assert broken == 0, f"{table_name}: {broken} {SCD2_VIOLATION_MESSAGES[rule]}"
    counts = df.agg(
        F.count("*").alias("versions"),
        F.countDistinct("vehicle_id").alias("vehicles"),
        F.sum(F.col("is_current").cast("int")).alias("current_versions"),
    ).first()
    return counts.asDict()


# COMMAND ----------

# MAGIC %md ## Gold: dim_vehicle (latest state) and fact_listing_history

# COMMAND ----------


def build_current_dim_vehicle(versions_df: DataFrame) -> DataFrame:
    """
    dim_vehicle: one row per vehicle ever seen with its latest known state (SCD Type 1 in Gold, rebuilt from Silver
    on every run) and the business-ready attributes of the main dim_vehicle, plus the Unknown member (-1).
    `is_active` = the vehicle exists in the source now (it has a current Silver version); a sold vehicle stays with
    is_active = false, so its rows in fact_listing_history still have a vehicle. Current state = WHERE is_active.
    """
    latest = Window.partitionBy("vehicle_id").orderBy(F.desc("change_seq"))
    dim = (
        versions_df.withColumn("_latest", F.row_number().over(latest) == 1).filter("_latest")
        .select(
            surrogate_key("vehicle_id").alias("vehicle_key"),
            "vehicle_id",
            *vehicle_attributes(),
            F.col("is_current").alias("is_active"),
        )
        .select(*CURRENT_DIM_VEHICLE_COLUMNS)
    )
    return with_unknown_member(
        dim, "vehicle_key",
        {"vehicle_id": None, "vin": None, "listing_url": None, "manufacturer_source": "unknown", "is_active": False},
    )


def check_current_dim_vehicle(dim_df: DataFrame, versions_df: DataFrame, table_name: str) -> int:
    """Documented columns, unique keys, one row per vehicle, active rows == current Silver versions.
    Returns the number of active vehicles."""
    assert_columns(dim_df, CURRENT_DIM_VEHICLE_COLUMNS, table_name)
    assert_unique(dim_df, ["vehicle_key"], table_name)
    vehicles = dim_df.filter(F.col("vehicle_key") != UNKNOWN_KEY)
    expected = versions_df.select("vehicle_id").distinct().count()
    assert vehicles.count() == expected, f"{table_name}: {vehicles.count()} vehicles, Silver has {expected}"
    active, current = vehicles.filter("is_active").count(), versions_df.filter("is_current").count()
    assert active == current, f"{table_name}: {active} active vehicles, Silver has {current} current versions"
    return active


def build_listing_history_fact(versions_df: DataFrame) -> DataFrame:
    """
    fact_listing_history: one row per Silver version of a listing (the price history in Gold), linked to
    dim_vehicle by vehicle_key. `price_change` = price minus the price of the previous version of the same vehicle
    (null for its first version).
    """
    order = Window.partitionBy("vehicle_id").orderBy("change_seq")
    return (
        versions_df.withColumn("previous_price", F.lag("price").over(order))
        .select(
            F.col("version_key").alias("listing_version_key"),
            surrogate_key("vehicle_id").alias("vehicle_key"),
            date_key(F.to_date("valid_from")).alias("valid_from_date_key"),
            "valid_from", "valid_to", "is_current", "change_op", "change_seq",
            "price", "previous_price",
            (F.col("price") - F.col("previous_price")).alias("price_change"),
            "currency", "odometer", "is_valid",
        )
    )


def check_listing_history_fact(fact_df: DataFrame, dim_df: DataFrame, versions_df: DataFrame, table_name: str) -> int:
    """Documented columns, one row per Silver version, unique keys, every vehicle in dim_vehicle. Returns the rows."""
    assert_columns(fact_df, LISTING_HISTORY_FACT_COLUMNS, table_name)
    assert_unique(fact_df, ["listing_version_key"], table_name)
    rows, versions = fact_df.count(), versions_df.count()
    assert rows == versions, f"{table_name}: {rows} rows, Silver has {versions} versions"
    assert_foreign_key(fact_df, "vehicle_key", dim_df, "vehicle_key", table_name)
    return rows


def write_scd2_gold(versions_df: DataFrame, gold_path_of, dev_mode: bool, log) -> dict:
    """Build, check and overwrite dim_vehicle and fact_listing_history (shared by notebooks 11 and 15)."""
    dim_df = build_current_dim_vehicle(versions_df).cache()
    active = check_current_dim_vehicle(dim_df, versions_df, "dim_vehicle")
    fact_df = build_listing_history_fact(versions_df).cache()
    fact_rows = check_listing_history_fact(fact_df, dim_df, versions_df, "fact_listing_history")
    for table_name, df in (("dim_vehicle", dim_df), ("fact_listing_history", fact_df)):
        write_delta_table(df, gold_path_of(table_name, dev_mode), num_files=1)
    dim_rows = dim_df.count() - 1
    log.info(f"dim_vehicle: {dim_rows} vehicles ({active} active) -> {gold_path_of('dim_vehicle', dev_mode)}")
    log.info(f"fact_listing_history: {fact_rows} rows -> {gold_path_of('fact_listing_history', dev_mode)}")
    return {"dim_df": dim_df, "fact_df": fact_df, "vehicles": dim_rows, "active": active, "fact_rows": fact_rows}
