"""
The incremental file load as a readable report for a presentation (documentation/incremental_load.md).

Runs the same steps as `incremental.run_demo` (original file in five days, then per day: original -> source ->
Bronze -> Silver SCD2 -> Gold -> data quality rules -> one row in the run log), plus a re-run without a new day, a
crash of the Bronze load and a run whose data quality check fails. All technical output (Spark, notebook logs) goes
to incremental_data/presentation.log; the screen shows a formatted English report.

Usage:  .venv/bin/python -m incremental.presentation [--days 5]
"""

import argparse
import os
import sys
import time

from pyspark.sql import functions as F

from cdc import local_pipeline, report_format
from cdc.report_format import banner, check, line, n, section, shown, table
from incremental import prepare_original, run_demo, settings, verify

LOG_FILE = settings.DEMO_DIR / "presentation.log"
EXTRACT, INGEST, SILVER, GOLD = (step.removesuffix(".py") for step in run_demo.STEPS)


def quiet():
    return report_format.quiet(LOG_FILE)


def relative(path) -> str:
    return os.path.relpath(path, settings.PROJECT_ROOT)


def read_delta(spark, path):
    return spark.read.format("delta").load(str(path))


def history_df(spark):
    return read_delta(spark, settings.SILVER_DIR / "vehicle_listings_history")


def logged_day(spark, paths: dict, dq_overrides: dict = None) -> dict:
    with quiet():
        return run_demo.run_logged_day(spark, paths, dq_overrides)


def run_log_line(row: dict) -> None:
    dq = f"DQ {row['dq_rules'] - row['dq_failed']}/{row['dq_rules']} rules passed" if row.get("dq_rules") else "no DQ"
    line("Run log:", f"run_id {row['run_id'][:8]}… {row['status']}, {dq}, {row['duration_seconds']:.0f} s")


# ---------- example ----------


def show_example(spark, paths: dict) -> None:
    history = history_df(spark)
    vehicle_id = (
        history.groupBy("vehicle_id").count().join(history.filter("is_current"), "vehicle_id")
        .orderBy(F.desc("count"), "vehicle_id").first().vehicle_id
    )
    section(f"Example: a listing that changed over the days  (vehicle_id {vehicle_id})")

    with quiet():
        ns = local_pipeline.namespace(spark, **paths)
        source = ns["read_records"](ns["source_path"]()).filter(F.col("id") == vehicle_id).orderBy("change_seq").collect()
    print("  1) Its records in the source file (what arrived, day by day):")
    table(["updated_at", "change_seq", "price", "odometer", "condition", "title_status"],
          [[r.updated_at, r.change_seq, shown(r.price), shown(r.odometer), shown(r.condition), shown(r.title_status)]
           for r in source])

    rows = history.filter(F.col("vehicle_id") == vehicle_id).orderBy("change_seq").collect()
    print("\n  2) Silver history (vehicle_listings_history, every version):")
    table(["change", "change_seq", "price", "odometer", "condition", "valid_from", "valid_to", "is_current"],
          [[r.change_op, r.change_seq, shown(r.price), shown(r.odometer), shown(r.condition),
            r.valid_from.strftime("%Y-%m-%d"), r.valid_to.strftime("%Y-%m-%d") if r.valid_to else "-", r.is_current]
           for r in rows])

    dim = read_delta(spark, settings.GOLD_DIR / "incremental" / "dim_vehicle").filter(F.col("vehicle_id") == vehicle_id)
    print("\n  3) Gold dim_vehicle (one row per vehicle, its latest state):")
    table(["vehicle_key", "manufacturer", "model", "year", "condition", "title_status", "is_active"],
          [[g.vehicle_key, g.manufacturer, g.model, shown(g.manufacture_year), g.condition, g.title_status, g.is_active]
           for g in dim.collect()])

    vehicle_key = dim.first().vehicle_key
    facts = read_delta(spark, settings.GOLD_DIR / "incremental" / "fact_listing_history") \
        .filter(F.col("vehicle_key") == vehicle_key).orderBy("change_seq").collect()
    print("\n  4) Gold fact_listing_history (the price history, linked by vehicle_key):")
    table(["valid_from_date_key", "change", "price", "previous_price", "price_change", "odometer", "is_current"],
          [[f.valid_from_date_key, f.change_op, shown(f.price), shown(f.previous_price), shown(f.price_change),
            shown(f.odometer), f.is_current] for f in facts])


# ---------- the report ----------


def main(days: int = settings.DAYS) -> None:
    run_demo.reset_demo_folder()
    saved_stderr = report_format.redirect_stderr_to_log(LOG_FILE)
    started = time.time()
    try:
        banner("INCREMENTAL FILE LOAD - watermarks, SCD2 history in Silver, Gold dimension + history fact, run log")
        print(" Task: split a file into fifths (one day each); every run moves the NEXT day from the original file")
        print(" into a new source file that feeds Bronze. Watermarks remember how far every load has come.")
        print(" Every run ends with data quality rules and writes one row to the run log.")
        print(f" Technical output (Spark, notebook logs) goes to {relative(LOG_FILE)}")

        section("STEP 1  The original file")
        with quiet():
            summary = prepare_original.main()
        all_days = [day for day, _, _ in summary][:days]
        line("Source:", "data/FourthSourceSystem, 106,970 listings, shuffled and split into 5 fifths")
        line("Changes:", "from day 2 on, ~3 % of the earlier listings drop their price, ~0.5 % change condition")
        line("File:", relative(settings.ORIGINAL_FILE))
        table(["day (updated_at)", "new listings", "changed listings", "records"],
              [[day, n(new), n(changed), n(new + changed)] for day, new, changed in summary])
        print(f"  Every record also has change_seq (1 .. {n(sum(a + b for _, a, b in summary))}): the order in which"
              " things happened.")

        with quiet():
            spark = local_pipeline.spark_session()
            local_pipeline.build_brand_lookup(spark, bronze=settings.BRONZE_DIR, silver=settings.SILVER_DIR)
        paths = verify.demo_paths()

        rows = []
        for number, day in enumerate(all_days, start=1):
            section(f"DAY {number}  ({day})")
            run = logged_day(spark, paths)
            out, log_row = run["outputs"], run["row"]
            extract, ingest, silver, gold = out[EXTRACT], out[INGEST], out[SILVER], out[GOLD]
            by_op = silver.get("by_op", {})
            line("Extract:", f"watermark original_to_source {extract.get('watermark') or 'none (first run)'} -> next day "
                             f"{day}: {n(extract.get('records', 0))} records appended to the source file")
            line("Ingest:", f"watermark source_to_bronze {ingest.get('watermark') or 'none (first run)'}: "
                            f"{n(ingest.get('ingested_records', 0))} new records -> Bronze partition ingestion_date={day}")
            line("Silver:", f"read {n(silver.get('read_count', 0))} Bronze records, {n(silver.get('new_count', 0))} new "
                            f"after the watermark ({n(by_op.get('I', 0))} new listings, {n(by_op.get('U', 0))} changes): "
                            f"{n(silver.get('inserted', 0))} new versions, {n(silver.get('closed', 0))} versions closed")
            line("Gold:", f"dim_vehicle {n(gold['gold']['vehicles'])} vehicles, fact_listing_history "
                          f"{n(gold['gold']['fact_rows'])} rows (the price history)")
            line("Watermarks:", f"original_to_source = {day}, source_to_bronze = {day}")
            run_log_line(log_row)

            with quiet():
                result = verify.verify_day(spark, all_days[:number], paths)
            check(f"Both watermarks moved to {day}")
            check(f"Source file and Bronze hold exactly the days {all_days[0]} .. {day}")
            check("Silver current state == the latest record of every listing in the source (same cleaning)")
            check(f"Silver has exactly one version per real change ({n(result['silver_versions'])} versions)")
            check("SCD2 rules: one current version per listing, no overlapping periods, one I version per listing")
            check(f"Gold: one active vehicle per current Silver version ({n(result['current_vehicles'])}), "
                  f"one history row per Silver version")
            check(f"Data quality rules stored in dq_results with the run_id of the log ({log_row['dq_rules']} rules)",
                  log_row["dq_failed"] == 0)
            rows.append([day, n(result["records_loaded"]), n(result["source_records"]), n(result["silver_versions"]),
                         n(result["current_vehicles"])])

        section("RE-RUN WITHOUT A NEW DAY")
        versions = history_df(spark).count()
        run = logged_day(spark, paths)
        exits = [run["outputs"][step].get("notebook_exit_value") for step in (EXTRACT, INGEST, SILVER)]
        line("Extract:", f"{exits[0]} (the watermark is on the last day of the original file)")
        line("Ingest:", f"{exits[1]} (no record after the watermark)")
        line("Silver:", f"{exits[2]}")
        run_log_line(run["row"])
        check(f"Nothing changed (Silver still has {n(versions)} versions); logged as {run['row']['status']}",
              run["row"]["status"] == "NOTHING_TO_DO" and history_df(spark).count() == versions)

        section("CRASH OF THE BRONZE LOAD (data written, watermark not moved)")
        with quiet():
            ns = local_pipeline.namespace(spark, **paths)
            ns["write_watermark"](ns["SOURCE_TO_BRONZE"], all_days[-2])
        line("Simulated:", f"watermark source_to_bronze set back to {all_days[-2]}, as if the run had crashed "
                           "before moving it")
        run = logged_day(spark, paths)
        line("Ingest:", f"loads {all_days[-1]} again ({n(run['outputs'][INGEST].get('ingested_records', 0))} records); "
                        "the partition is overwritten, not doubled")
        line("Silver:", f"{run['outputs'][SILVER].get('notebook_exit_value')}: it already has these records "
                        "(by change_seq)")
        run_log_line(run["row"])
        check(f"Nothing applied twice (Silver still has {n(versions)} versions)",
              run["outputs"][SILVER].get("notebook_exit_value") == "nothing to apply"
              and history_df(spark).count() == versions)

        section("A FAILED RUN (which step, and which rule?)")
        line("Simulated:", "a run whose data quality threshold is set so that one rule must fail")
        try:
            logged_day(spark, paths, {"fact_rows_vs_silver_versions": -1})
            failed_ok = False
        except AssertionError:
            failed_ok = True
        with quiet():
            log_df = read_delta(spark, settings.BRONZE_DIR / "_control" / "pipeline_run_log")
            failed = log_df.filter("status = 'FAILED'").orderBy(F.desc("started_at")).first()
            failing_rules = read_delta(spark, settings.SILVER_DIR / "dq_results").filter(
                (F.col("run_id") == failed.run_id) & (F.col("status") == "FAIL")).collect()
        line("Run log:", f"run_id {failed.run_id[:8]}… FAILED, failed_step = {failed.failed_step}")
        line("Error:", failed.error_message.splitlines()[0])
        line("dq_results:", f"same run_id -> {len(failing_rules)} failed rule(s):")
        for rule in failing_rules:
            print(f"                - {rule.table_name}.{rule.rule_name}: {rule.message}")
        check("The run stopped, the log says WHERE it failed, dq_results says WHICH rule and WHY",
              failed_ok and failed.failed_step == "16_scd2_dq_checks" and len(failing_rules) == 1)

        section("SUMMARY")
        table(["day", "records loaded", "records in source", "Silver versions", "active vehicles (Gold)"], rows)
        print("\n  - Every run read only ONE new day from the original file, not the whole file.")
        print("  - Silver versions > vehicles: Silver keeps every price and condition a listing had (the history).")
        print("  - Gold: dim_vehicle has one row per vehicle; fact_listing_history has the price history.")

        banner("REAL EXAMPLE FROM THIS RUN")
        show_example(spark, paths)

        banner("THE RUN LOG (bronze/_control/pipeline_run_log, one row per run)")
        log_rows = log_df.orderBy("started_at").collect()
        table(["#", "status", "day", "watermark", "Bronze new", "Silver versions", "new / closed", "Gold dim / fact",
               "DQ failed", "failed_step"],
              [[i, r.status, shown(r.processed_day), f"{shown(r.watermark_before)} -> {shown(r.watermark_after)}",
                n(r.bronze_new_records or 0), n(r.silver_versions or 0),
                f"{n(r.new_versions or 0)} / {n(r.closed_versions or 0)}",
                f"{n(r.gold_dim_rows or 0)} / {n(r.gold_fact_rows or 0)}",
                f"{shown(r.dq_failed)}/{shown(r.dq_rules)}", shown(r.failed_step)]
               for i, r in enumerate(log_rows, start=1)])

        banner("THE WATERMARK TABLE AND THE FILES")
        with quiet():
            marks = ns["read_delta_table"](ns["watermarks_path"]()).orderBy("pipeline").collect()
        print(f"  Watermark table: {relative(settings.BRONZE_DIR / '_control' / 'watermarks')} (Delta)")
        table(["pipeline", "watermark_value", "updated_at_run"],
              [[m.pipeline, m.watermark_value, m.updated_at_run.strftime("%Y-%m-%d %H:%M:%S")] for m in marks])
        print("\n  Look at the files yourself:")
        print(f"  ls {relative(settings.ORIGINAL_FILE.parent)}            # the original file (all 5 days)")
        print(f"  ls {relative(settings.LANDING_DIR / 'IncrementalSource' / 'source')}              # the new source: one file per day")
        print(f"  ls {relative(settings.BRONZE_DIR / 'IncrementalListings')}               # one Bronze partition per day")
        print(f"\n Finished in {time.time() - started:.0f} s. All checks passed.")
        spark.stop()
    except AssertionError as error:
        print(f"\n  [FAILED] {error}\n  Details: {LOG_FILE}")
        raise SystemExit(1)
    finally:
        report_format.restore_stderr(saved_stderr)
        sys.stdout.flush()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--days", type=int, default=settings.DAYS)
    main(parser.parse_args().days)
