"""
Check of the incremental file load after a day (documentation/incremental_load.md):

- both watermarks point to the day; the source and Bronze hold exactly the days loaded so far;
- Silver: the current versions equal the latest record of every listing in the source (same cleaning, same hash
  of the business columns); the number of versions equals the number of records that changed a business value;
  the SCD2 rules hold;
- Gold: one active dim_vehicle row per current Silver version, one fact_listing_history row per Silver version.
"""

from pyspark.sql import functions as F

from cdc import local_pipeline
from incremental import settings


def demo_paths() -> dict:
    return {"landing": settings.LANDING_DIR, "bronze": settings.BRONZE_DIR, "silver": settings.SILVER_DIR,
            "gold": settings.GOLD_DIR}


def verify_day(spark, days_loaded: list, paths: dict = None) -> dict:
    paths = paths or demo_paths()
    ns = local_pipeline.namespace(spark, **paths)
    last_day = days_loaded[-1]

    for name in (ns["ORIGINAL_TO_SOURCE"], ns["SOURCE_TO_BRONZE"]):
        assert ns["read_watermark"](name) == last_day, f"watermark {name} = {ns['read_watermark'](name)}, not {last_day}"
    source_df = ns["read_records"](ns["source_path"]())
    source_days = sorted(r.updated_at for r in source_df.select("updated_at").distinct().collect())
    assert source_days == days_loaded, f"source has days {source_days}, expected {days_loaded}"
    bronze_days = ns["list_ingestion_dates"](ns["INCREMENTAL_BRONZE_FOLDER"])
    assert bronze_days == days_loaded, f"Bronze has days {bronze_days}, expected {days_loaded}"

    history = ns["read_delta_table"](ns["history_silver_path"](False))
    counts = ns["check_scd2_versions"](history, "vehicle_listings_history")
    lookup = ns["read_delta_table"](ns["brand_lookup_path"](False)).select("model_normalized", "manufacturer")
    expected_current, expected_count = ns["expected_from_source"](source_df, lookup)
    current = history.filter("is_current").select("vehicle_id", "row_hash")
    differing = expected_current.exceptAll(current).count() + current.exceptAll(expected_current).count()
    assert differing == 0, f"Silver current state differs from the latest source records in {differing} rows"
    assert counts["versions"] == expected_count, f"Silver has {counts['versions']} versions, expected {expected_count}"
    inserts = history.filter("change_op = 'I'").count()
    assert inserts == counts["vehicles"], f"Silver: {inserts} first versions (I) for {counts['vehicles']} listings"

    dim = ns["read_delta_table"](ns["incremental_gold_path"]("dim_vehicle", False)).filter("vehicle_key <> -1")
    assert dim.filter("is_active").count() == counts["current_versions"], "Gold active vehicles != current Silver"
    fact = ns["read_delta_table"](ns["incremental_gold_path"]("fact_listing_history", False))
    assert fact.count() == counts["versions"], "Gold fact_listing_history does not have one row per Silver version"

    source_records = source_df.count()
    day_records = source_df.filter(F.col("updated_at") == last_day).count()
    print(f"Verified {last_day}: watermarks, source and Bronze days, Silver current state == source, "
          f"{counts['versions']} versions, Gold {dim.count()} vehicles and {fact.count()} history rows")
    return {"day": last_day, "records_loaded": day_records, "source_records": source_records,
            "silver_versions": counts["versions"], "current_vehicles": counts["current_versions"]}
