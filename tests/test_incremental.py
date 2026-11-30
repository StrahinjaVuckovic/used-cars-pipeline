"""
Tests for the incremental file load (documentation/incremental_load.md): building the original file
(incremental/prepare_original.py) and the notebooks 12 (original -> source), 13 (source -> Bronze), 14 (Silver SCD2)
and 15 (Gold current state), on a small hand-made original file. The run on the full Fourth file is the demo
`python -m incremental.run_demo`.
"""

import datetime
import shutil
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from cdc import db, local_pipeline
from incremental import prepare_original
from incremental import run_demo
from incremental.run_demo import STEPS

DAYS = ["2026-11-01", "2026-11-02", "2026-11-03"]


def raw(index: int, **changes) -> dict:
    row = {c: None for c in db.COLUMN_NAMES}
    row.update({
        "id": f"{index:012x}", "url": f"https://x.craigslist.org/cto/d/city-2015-ford-f-150/{index}.html",
        "region": "x", "price": 10000.0 + index, "year": 2015.0, "model": "f-150", "condition": "excellent",
        "fuel": "gas", "odometer": 80000.0, "title_status": "clean", "transmission": "automatic", "state": "ca",
        "posting_date": "2021-04-01", "source_system_id": 2, "source_system_name": "CarGurus", "currency": "USD",
    })
    row.update(changes)
    return row


ROWS = [raw(i) for i in range(1, 13)]
RATES = {"price_drop": 0.5, "attribute_change": 0.0}  # half of the published listings drop their price every day


def build(rows=ROWS, days=len(DAYS)):
    return prepare_original.build_original(rows, days=days, seed=7, start_date=datetime.date(2026, 11, 1),
                                           rates=RATES)


# ---------- the original file ----------


def test_original_is_split_into_days_with_new_and_changed_listings():
    records = build()
    summary = prepare_original.summarize(records)
    assert [day for day, _, _ in summary] == DAYS
    assert [new for _, new, _ in summary] == [4, 4, 4]          # thirds of 12 listings
    assert [changed for _, _, changed in summary] == [0, 2, 4]  # half of the 4 / 8 already published
    assert [r["change_seq"] for r in records] == list(range(1, len(records) + 1))
    assert build() == records                                   # deterministic


def test_changes_only_touch_listings_published_on_an_earlier_day():
    first_day = {}
    per_day = {}
    for record in build():
        first_day.setdefault(record["id"], record["updated_at"])
        per_day.setdefault((record["id"], record["updated_at"]), 0)
        per_day[(record["id"], record["updated_at"])] += 1
        if record["updated_at"] != first_day[record["id"]]:
            assert record["updated_at"] > first_day[record["id"]]
            assert record["price"] < 10000.0 + int(record["id"], 16)  # a price drop
    assert max(per_day.values()) == 1  # at most one record per listing and day


def test_split_into_days_keeps_every_row():
    parts = prepare_original.split_into_days(list(range(11)), 5)
    assert [len(p) for p in parts] == [2, 2, 3, 2, 2] and sum(parts, []) == list(range(11))


# ---------- the notebooks, day by day ----------


@pytest.fixture(autouse=True)
def release_cached_data(spark):
    yield
    spark.catalog.clearCache()


def make_lake(spark, root: Path, records) -> dict:
    paths = {name: root / name for name in ("landing", "bronze", "silver", "gold")}
    prepare_original.write_original(
        records, paths["landing"] / "IncrementalSource" / "original" / "listings_original.jsonl"
    )
    spark.createDataFrame([("f-150", "ford")], "model_normalized STRING, manufacturer STRING") \
        .write.format("delta").save(str(paths["silver"] / "brand_lookup"))
    return paths


def run_step(spark, lake, step):
    return local_pipeline.run(spark, step, **lake).get("notebook_exit_value")


def history(spark, lake):
    return spark.read.format("delta").load(str(lake["silver"] / "vehicle_listings_history"))


@pytest.fixture(scope="module")
def loaded(spark, tmp_path_factory):
    """All three days loaded one by one; returns the lake and what each day left behind."""
    lake = make_lake(spark, tmp_path_factory.mktemp("incremental"), build())
    after = []
    for _ in DAYS:
        run = run_demo.run_logged_day(spark, lake)  # the four notebooks + the DQ rules + one run log row
        exits = list(run_demo.exit_values(run).values())
        namespace = local_pipeline.namespace(spark, **lake)
        after.append({
            "exits": exits,
            "log": run["row"],
            "watermarks": (namespace["read_watermark"]("original_to_source"), namespace["read_watermark"]("source_to_bronze")),
            "source_days": sorted(r.updated_at for r in namespace["read_records"](namespace["source_path"]())
                                  .select("updated_at").distinct().collect()),
            "bronze_days": namespace["list_ingestion_dates"]("IncrementalListings"),
            "versions": history(spark, lake).count(),
            "ops": {r.change_op: r["count"] for r in history(spark, lake).groupBy("change_op").count().collect()},
        })
    return lake, after


def test_every_run_moves_one_day_through_all_layers(loaded):
    _, after = loaded
    for number, state in enumerate(after, start=1):
        assert state["exits"] == [None] * 5  # every step did its work (4 notebooks + DQ)
        assert state["watermarks"] == (DAYS[number - 1], DAYS[number - 1])
        assert state["source_days"] == DAYS[:number] == state["bronze_days"]


def test_silver_versions_grow_with_new_and_changed_listings(loaded):
    _, after = loaded
    assert [state["versions"] for state in after] == [4, 4 + 4 + 2, 4 + 4 + 2 + 4 + 4]
    assert after[-1]["ops"] == {"I": 12, "U": 6}


def test_current_state_is_the_latest_record_of_every_listing(spark, loaded):
    lake, _ = loaded
    latest = {}
    for record in build():
        latest[record["id"]] = record["price"]
    current = {r.vehicle_id: float(r.price) for r in history(spark, lake).filter("is_current").collect()}
    assert current == latest


def test_changed_listing_has_a_closed_and_a_current_version(spark, loaded):
    lake, _ = loaded
    versions = history(spark, lake)
    changed_id = versions.filter("change_op = 'U'").orderBy("change_seq").first().vehicle_id
    rows = versions.filter(F.col("vehicle_id") == changed_id).orderBy("valid_from").collect()
    assert rows[0].change_op == "I" and not rows[0].is_current and rows[0].valid_to == rows[1].valid_from
    assert rows[-1].is_current and rows[-1].valid_to is None
    assert rows[1].price < rows[0].price


def test_gold_has_one_current_row_per_vehicle(spark, loaded):
    lake, _ = loaded
    dim = spark.read.format("delta").load(str(lake["gold"] / "incremental" / "dim_vehicle"))
    assert dim.filter("vehicle_key <> -1").count() == 12
    assert dim.filter("vehicle_key <> -1").select("vehicle_id").distinct().count() == 12
    assert dim.filter("vehicle_key = -1").count() == 1


def read_delta(spark, path):
    return spark.read.format("delta").load(str(path))


def test_gold_fact_holds_the_price_history(spark, loaded):
    lake, after = loaded
    fact = read_delta(spark, lake["gold"] / "incremental" / "fact_listing_history")
    assert fact.count() == after[-1]["versions"]                       # one row per Silver version
    changed = history(spark, lake).filter("change_op = 'U'").orderBy("change_seq").first().vehicle_id
    rows = (fact.join(read_delta(spark, lake["gold"] / "incremental" / "dim_vehicle")
                      .filter(F.col("vehicle_id") == changed).select("vehicle_key"), "vehicle_key")
            .orderBy("change_seq").collect())
    assert rows[0].previous_price is None and rows[0].price_change is None and rows[0].change_op == "I"
    assert rows[1].previous_price == rows[0].price and rows[1].price_change == rows[1].price - rows[0].price < 0
    assert [r.is_current for r in rows][-1] is True and sum(r.is_current for r in rows) == 1


def test_dimension_marks_every_vehicle_active(spark, loaded):
    lake, _ = loaded
    dim = read_delta(spark, lake["gold"] / "incremental" / "dim_vehicle").filter("vehicle_key <> -1")
    assert dim.count() == 12 and dim.filter("is_active").count() == 12  # no deletes in the file load


def test_every_daily_run_writes_one_succeeded_row_with_the_layer_counts(spark, loaded):
    lake, after = loaded
    log = read_delta(spark, lake["bronze"] / "_control" / "pipeline_run_log").orderBy("started_at").collect()
    assert [r.status for r in log] == ["SUCCEEDED"] * 3 and [r.processed_day for r in log] == DAYS
    last = log[-1]
    assert (last.watermark_before, last.watermark_after) == (DAYS[1], DAYS[2])
    assert last.bronze_new_records == 4 + 4 and last.new_versions == 8 and last.closed_versions == 4
    assert (last.source_records, last.bronze_total_records) == (18, 18)
    assert (last.silver_versions, last.silver_current, last.gold_dim_rows, last.gold_fact_rows) == (18, 12, 12, 18)
    assert (last.dq_rules, last.dq_failed) == (10, 0) and last.failed_step is None


def test_dq_results_share_the_run_id_of_the_log(spark, loaded):
    lake, after = loaded
    results = read_delta(spark, lake["silver"] / "dq_results").filter(F.col("run_id") == after[-1]["log"]["run_id"])
    assert results.count() == 10 and results.filter("status = 'PASS'").count() == 10


def copy_lake(loaded, tmp_path) -> dict:
    return {name: Path(shutil.copytree(path, tmp_path / name)) for name, path in loaded[0].items()}


def test_rerun_without_a_new_day_is_logged_as_nothing_to_do(spark, loaded, tmp_path):
    lake = copy_lake(loaded, tmp_path)
    run = run_demo.run_logged_day(spark, lake)
    assert run["row"]["status"] == "NOTHING_TO_DO" and run["row"]["new_versions"] == 0


def test_failed_dq_rule_is_logged_with_the_step_and_found_in_dq_results(spark, loaded, tmp_path):
    """Mentor's idea: the run log says which step failed, dq_results (same run_id) which rule and why."""
    lake = copy_lake(loaded, tmp_path)
    with pytest.raises(AssertionError, match="fact_rows_vs_silver_versions"):
        run_demo.run_logged_day(spark, lake, dq_overrides={"fact_rows_vs_silver_versions": -1})
    failed = read_delta(spark, lake["bronze"] / "_control" / "pipeline_run_log").filter("status = 'FAILED'").collect()
    assert len(failed) == 1 and failed[0].failed_step == "16_scd2_dq_checks"
    assert "data quality error rule(s) failed" in failed[0].error_message and failed[0].dq_failed == 1
    rule = read_delta(spark, lake["silver"] / "dq_results").filter(
        (F.col("run_id") == failed[0].run_id) & (F.col("status") == "FAIL")
    ).collect()
    assert [r.rule_name for r in rule] == ["fact_rows_vs_silver_versions"]


def test_failing_step_is_logged_before_the_error_is_raised(spark, tmp_path):
    lake = make_lake(spark, tmp_path, build())
    shutil.rmtree(lake["landing"] / "IncrementalSource" / "original")  # the extract step cannot read the original
    with pytest.raises(Exception):
        run_demo.run_logged_day(spark, lake)
    row = read_delta(spark, lake["bronze"] / "_control" / "pipeline_run_log").first()
    assert (row.status, row.failed_step) == ("FAILED", "12_incremental_extract_source")
    assert row.error_message and row.silver_versions is None  # nothing in Silver yet


def test_rerun_without_a_new_day_changes_nothing(spark, loaded, tmp_path):
    lake = {name: Path(shutil.copytree(path, tmp_path / name)) for name, path in loaded[0].items()}
    versions = history(spark, lake).count()
    exits = [run_step(spark, lake, step) for step in STEPS[:3]]
    assert exits == ["nothing to extract", "nothing to ingest", "nothing to apply"]
    assert history(spark, lake).count() == versions


def test_bronze_load_repeated_after_a_crash_changes_nothing_in_silver(spark, loaded, tmp_path):
    """Data written, watermark not moved: the next run loads the same day again; Silver skips it by change_seq."""
    lake = {name: Path(shutil.copytree(path, tmp_path / name)) for name, path in loaded[0].items()}
    before = sorted(history(spark, lake).collect())
    local_pipeline.namespace(spark, **lake)["write_watermark"]("source_to_bronze", DAYS[-2])
    assert run_step(spark, lake, STEPS[1]) is None              # the last day is loaded into Bronze again
    assert run_step(spark, lake, STEPS[2]) == "nothing to apply"
    assert sorted(history(spark, lake).collect()) == before


def test_bronze_load_needs_the_source(spark, tmp_path):
    lake = make_lake(spark, tmp_path, build())
    with pytest.raises(AssertionError, match="run 12_incremental_extract_source first"):
        run_step(spark, lake, STEPS[1])
