"""
The whole CDC demo, end to end (documentation/cdc.md):

  day 0  load the source database (80 % of a sample), create the slot + initial snapshot, Silver, Gold, DQ, verify
  day N  simulator changes the database -> reader lands the WAL changes in Bronze -> Silver MERGE -> Gold
         (dim_vehicle + fact_listing_history) -> DQ rules -> one row in the run log -> verify

With --crash-test the reader "dies" on the last day after writing the changes but before confirming them; the
next read delivers the same changes again and Silver must not change (at-least-once + idempotent Silver).

Usage:  .venv/bin/python -m cdc.run_demo --days 3 --crash-test
Needs Docker (the source database) and Java 17 (local Spark). Writes only to cdc_data/ (gitignored).
"""

import argparse
import json
import shutil
import subprocess
import time

from cdc import cdc_reader, db, load_initial, local_pipeline, settings, simulate_changes, verify


def ensure_database() -> None:
    if db.is_available():
        return
    print("Starting the source database (docker compose)...")
    subprocess.run(
        ["docker", "compose", "--env-file", str(settings.PROJECT_ROOT / ".env"), "up", "-d", "--build", "--wait"],
        cwd=settings.PROJECT_ROOT / "cdc", check=True,
    )


def reset_demo_folder() -> None:
    assert settings.DEMO_DIR.name == "cdc_data" and settings.DEMO_DIR.parent == settings.PROJECT_ROOT
    shutil.rmtree(settings.DEMO_DIR, ignore_errors=True)


def history_size(spark) -> int:
    return spark.read.format("delta").load(str(settings.SILVER_DIR / "vehicle_listings_cdc")).count()


SILVER_STEP, GOLD_STEP, DQ_STEP = "10_silver_listing_changes.py", "11_gold_cdc_vehicle_history.py", "16_scd2_dq_checks.py"
DEMO_PATHS = {"bronze": settings.BRONZE_DIR, "silver": settings.SILVER_DIR, "gold": settings.GOLD_DIR}


def reader_step(crash_before_ack: bool = False, snapshot: bool = False):
    """The capture step of a run: the initial snapshot (once) or reading the new changes from the WAL."""
    def step(run_id: str) -> dict:
        return cdc_reader.create_slot_and_snapshot() if snapshot else cdc_reader.read_changes(crash_before_ack=crash_before_ack)
    step.__name__ = "cdc_snapshot" if snapshot else "cdc_reader"
    return step


def run_steps(spark, capture, dq_overrides: dict = None) -> list:
    """Capture -> Silver -> Gold -> data quality rules."""
    return [
        capture,
        local_pipeline.notebook_step(spark, SILVER_STEP, DEMO_PATHS),
        local_pipeline.notebook_step(spark, GOLD_STEP, DEMO_PATHS),
        local_pipeline.notebook_step(spark, DQ_STEP, DEMO_PATHS,
                                     {"pipeline": "cdc", "threshold_overrides": json.dumps(dq_overrides or {})}),
    ]


def describe(outputs: dict) -> dict:
    """The run log fields of a CDC run: changes read from the WAL, Silver watermark (LSN) before / after, versions."""
    capture = outputs.get("cdc_reader") or outputs.get("cdc_snapshot") or {}
    silver = outputs.get(SILVER_STEP.removesuffix(".py"), {})
    exit_value = silver.get("notebook_exit_value")
    after = silver["applied_watermark"](silver["history_df"]) if "history_df" in silver else silver.get("watermark")
    try:
        conn = db.connect()
        try:
            source_records = db.row_count(conn)
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 – the source database may be the reason the run failed
        source_records = None
    return {
        "changes_read": capture.get("events"),
        "watermark_before": None if silver.get("watermark") is None else str(silver["watermark"]),
        "watermark_after": None if after is None else str(after),
        "source_records": source_records,
        "bronze_new_records": capture.get("events"),
        "new_versions": silver.get("inserted", 0 if exit_value else None),
        "closed_versions": silver.get("closed", 0 if exit_value else None),
        "nothing_to_do": capture.get("events") == 0 and exit_value == "nothing to apply",
    }


def logged_run(spark, capture, dq_overrides: dict = None) -> dict:
    """One CDC run with its row in the run log (bronze/_control/pipeline_run_log)."""
    return local_pipeline.run_pipeline_logged(spark, "cdc", run_steps(spark, capture, dq_overrides), DEMO_PATHS,
                                              describe)


def main(days: int, crash_test: bool, spark=None) -> list:
    own_session = spark is None
    ensure_database()
    reset_demo_folder()
    load_initial.main()

    spark = spark or local_pipeline.spark_session()
    local_pipeline.build_brand_lookup(spark)
    started = time.time()
    first_run = logged_run(spark, reader_step(snapshot=True))
    assert first_run["row"]["status"] == "SUCCEEDED", first_run["row"]
    report = [{"day": 0, "changes": 0, **verify.verify(spark, expected_sold=0),
               "seconds": round(time.time() - started, 1)}]

    sold_total = 0
    for day in range(1, days + 1):
        changes = simulate_changes.main(day)
        sold_total += changes["deletes"]
        started = time.time()
        crash = None
        if crash_test and day == days:
            first = logged_run(spark, reader_step(crash_before_ack=True))
            versions_before = history_size(spark)
            again = logged_run(spark, reader_step())  # the same changes are delivered again
            assert again["row"]["changes_read"] == first["row"]["changes_read"], "the changes were not delivered again"
            assert again["row"]["new_versions"] == 0, "Silver applied a re-delivered change twice"
            assert history_size(spark) == versions_before
            crash = f"re-delivered {again['row']['changes_read']} changes, Silver unchanged"
            read = first["row"]
        else:
            read = logged_run(spark, reader_step())["row"]
        assert read["status"] == "SUCCEEDED" and read["dq_failed"] == 0, read
        repeat = cdc_reader.read_changes()  # nothing new: a second read must find no changes
        assert repeat["events"] == 0
        report.append({
            "day": day, "changes": read["changes_read"], **verify.verify(spark, expected_sold=sold_total),
            "seconds": round(time.time() - started, 1), **({"crash_test": crash} if crash else {}),
        })

    print("\nDay | changes read | listings in source | Silver versions | Gold current vehicles | sold")
    for row in report:
        print(f"{row['day']:>3} | {row['changes']:>12} | {row['source_listings']:>18} | {row['silver_versions']:>15} "
              f"| {row['gold_current_vehicles']:>21} | {row['sold_listings']}")
    for row in report[1:]:
        share = 100 * row["changes"] / row["source_listings"]
        print(f"Day {row['day']}: {row['changes']} changes processed instead of {row['source_listings']} rows "
              f"of a full load ({share:.1f} %)")
    print(f"WAL still held by the slot: {cdc_reader.slot_lag_bytes()} bytes")
    (settings.DEMO_DIR / "demo_report.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    if own_session:
        spark.stop()
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--crash-test", action="store_true")
    arguments = parser.parse_args()
    main(arguments.days, arguments.crash_test)
