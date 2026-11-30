# Change Data Capture (CDC) demo with SCD Type 2 history

A local demonstration of how the pipeline would load listings if it could read the **database of a listing
platform** instead of receiving full files. It runs next to the daily pipeline and does not change it. Everything
runs on a laptop (Docker + local Spark), so it uses no Azure credits.

## Why CDC

The daily pipeline gets **full snapshots**: every file holds all listings, and Silver and Gold are overwritten
every day. That is simple, but it has three costs:

- **Work:** every row is processed every day, even though only a few percent changed.
- **No history:** an overwrite keeps only the latest state. A price drop, or the day a car was sold, is lost.
- **Deletes are invisible:** a listing that is missing from a file looks the same as a listing that was sold.

CDC captures **only the changes**: INSERT (new listing), UPDATE (new price, more kilometres, another condition)
and DELETE (sold).

| Method | How the changes are found | Fits when |
|---|---|---|
| Snapshot comparison | compare today's full file with yesterday's, key by key | the source only sends files |
| Timestamp / watermark | rows with `updated_at` after the last load | the source has a reliable `updated_at`; deletes are not seen |
| **Log-based** (this demo) | read the database's own write-ahead log | we may read the source database; sees every change, deletes included, in order |
| Triggers | the database writes every change into a change table | no log access; slows the source down |

The demo uses the **log-based** method. It is the most complete method and the one used in production with
Debezium.

## Architecture

```
data/FourthSourceSystem ─► sample of 20,000 listings, split: 80 % = database on day 0, 20 % = reserve of "new" listings

cdc/simulate_changes ─► PostgreSQL 16 (Docker, wal_level=logical, table listings, REPLICA IDENTITY FULL)
 (INSERT from the reserve,                │ write-ahead log (WAL)
  UPDATE price/km/condition,              ▼
  DELETE = sold)               cdc/cdc_reader ── replication slot + wal2json ──► bronze/ListingChanges/ingestion_date=…/*.json
                                                                                     │
                       notebooks/10_silver_listing_changes ──► silver/vehicle_listings_cdc   (every version, SCD2 columns)
                       notebooks/11_gold_cdc_vehicle_history ─► gold/cdc/dim_vehicle + gold/cdc/fact_listing_history
                       notebooks/16_scd2_dq_checks          ─► silver/dq_results       + one row in the run log
```

The PostgreSQL database plays the **source system** (the platform's operational database), not our storage.
Its table holds the **raw** listing columns exactly as in the files. Cleaning stays the job of Silver, with the
same functions as the file pipeline.

## Source side: reading the write-ahead log

- **WAL:** PostgreSQL writes every change to its write-ahead log before it changes the table (so it can recover
  after a crash). The log therefore contains every change, in commit order.
- **Logical decoding** turns the binary WAL records into readable row changes. The output plugin
  **wal2json** (format version 2) gives one JSON row per change. Each row has the action (I/U/D), the commit time,
  the WAL position (LSN), the new row (`columns`) and the old row (`identity`).
- **`REPLICA IDENTITY FULL`** on the table makes PostgreSQL log the *whole* old row of an UPDATE / DELETE, not
  only the primary key. Every event therefore carries a complete **before** image.
- **Replication slot:** our bookmark in the WAL. PostgreSQL keeps every WAL record after the slot's confirmed
  position until we confirm it, so a reader that is down for a while loses nothing. The cost: a reader that never
  comes back makes the database keep WAL forever. In production, the slot lag is monitored
  (`cdc_reader.slot_lag_bytes()`).
- **LSN** (Log Sequence Number), e.g. `0/1A2B3C`, is the position in the WAL. As a number
  (`lsn_num` = high << 32 | low), it orders all changes and serves as the watermark.

**Initial snapshot (once).** The slot is created with `CREATE_REPLICATION_SLOT … EXPORT_SNAPSHOT`, and the table
is read inside that exported snapshot. The table copy and the slot therefore start at the same point in the
log: no change is missed and none is counted twice (Debezium does the same). Snapshot rows become events with
`op = "R"`.

**Every run afterwards** (`cdc_reader.read_changes`):
1. peek all new changes (`pg_logical_slot_peek_changes`);
2. write them as one NDJSON file into Bronze, under a temporary name and then renamed, so Silver never sees
   half a file;
3. **only then** confirm (`pg_replication_slot_advance`, up to the end of the last transaction).

A crash between steps 2 and 3 means that the same changes are delivered again (**at-least-once**). Silver must
therefore be idempotent (below).

**Event format** (`bronze/ListingChanges/ingestion_date=YYYY-MM-DD/changes_<from>_<to>_<written at>.json`):

```json
{"op": "U", "lsn": "0/D1A2680", "lsn_num": 219817600, "commit_ts": "2026-11-24T15:24:25.123456Z",
 "table": "listings", "before": {"id": "…", "price": 15000.0, "…": "…"}, "after": {"id": "…", "price": 13500.0, "…": "…"}}
```

**Pitfall found during the demo – TOAST:** PostgreSQL stores long values (here: the long listing descriptions)
outside the row (TOAST). An UPDATE that does not change such a value does not repeat it in the WAL, so
wal2json leaves the column out of the new row. The first run therefore showed 304 listings whose description
"disappeared" after a price change. The reader now takes a missing column of an UPDATE from the old row; it is
unchanged by definition. Debezium has the same gap and writes a placeholder value instead.

## Silver: one table with every version (`10_silver_listing_changes`)

`silver/vehicle_listings_cdc` has the columns of `silver.vehicle_listings` plus:

| Column | Meaning |
|---|---|
| `version_key` | one version: `xxhash64(vehicle_id, change_seq, change_op)` |
| `row_hash` | SHA-256 of the cleaned business columns (lineage and DQ summary excluded) |
| `change_op` | R / I / U: the change that opened the version |
| `change_seq` | order of that change in the source: here its WAL position (`lsn_num` of the event) |
| `valid_from` / `valid_to` | commit time of the opening / closing change (event time from the WAL, not the processing time) |
| `valid_to_seq` | `change_seq` of the closing change (an UPDATE or the DELETE) |
| `is_current` | `valid_to` is null; **the current state is `WHERE is_current`** |

There are no separate "SCD tables": a version table with `valid_from`, `valid_to` and `is_current` *is* SCD
Type 2. The incremental file load ([`incremental_load.md`](incremental_load.md)) fills a table with exactly the
same columns: both use `notebooks/utils/scd2_helpers.py`, only the way the changes arrive differs. The column is
called `change_seq`, not `lsn_num`, because for the file it is a record number, not a WAL position.

Steps of one run:
1. Read the Bronze partitions from the newest date already in the table up to `ingestion_date`.
2. **Idempotency:** drop the events up to the watermark (highest applied LSN: the newest change that opened or
   closed a version) and repeated events. The snapshot is applied only on the first run.
3. Clean every row image with the **same** `clean_vehicle_listings` and `add_manufacturer` as the file
   pipeline. A DELETE uses its before image.
4. Per listing, in WAL order:
   - an R / I / U opens a version when the cleaned business values changed;
   - a change that repeats the current values is skipped;
   - a D closes the open version without opening a new one, so the sale time stays visible.
5. MERGE on `version_key`: new versions are inserted, and the versions they close get `valid_to`.
6. Check the whole table:
   - unique keys;
   - at most one current version per listing;
   - `valid_to` empty exactly when the version is current;
   - no overlapping periods.

## Gold: dim_vehicle and fact_listing_history (`11_gold_cdc_vehicle_history`)

Full rebuild from the Silver history on every run (`write_scd2_gold` in `notebooks/utils/scd2_helpers.py`, shared by
both demo flows; diagram [`scd2_gold_schema.dbml`](scd2_gold_schema.dbml)). Mentor's decisions: the dimension holds
the current state (2026-11-25), and the history of the measures goes into a fact table (2026-11-27).

- **`dim_vehicle`**:
  - one row per vehicle with its **latest known state** (SCD Type 1);
  - the same business-ready attributes and key as the main `gold.dim_vehicle` (without `has_service_history`);
  - **`is_active`**: the vehicle exists in the source now. A sold vehicle (CDC) stays with `is_active = false`, so
    its history rows still have a vehicle. The current state is `WHERE is_active`.
- **`fact_listing_history`**: one row per Silver version, linked by `vehicle_key`:

  | Column | Meaning |
  |---|---|
  | `listing_version_key` | the Silver version key |
  | `vehicle_key` | the vehicle in `dim_vehicle` |
  | `valid_from_date_key` | `yyyyMMdd`, the same keys as `gold.dim_date` |
  | `valid_from`, `valid_to`, `is_current` | the validity period of that version |
  | `change_op`, `change_seq` | the change that opened the version |
  | `price`, `previous_price`, `price_change` | the price, the price of the previous version, and the difference (null for the first) |
  | `currency`, `odometer`, `is_valid` | the other measures |

  It answers:
  - the price on a given day (`valid_from_date_key` / the validity period);
  - the current price (`is_current`);
  - how much and how often prices dropped (`price_change`).

## Data quality rules (`16_scd2_dq_checks`)

The last step of every run. The same rule engine and the same `silver/dq_results` table as the main pipeline
([`data_quality.md`](data_quality.md)), with rules for these flows. All rules are errors with the metric = broken rows
`<= 0`:

| Table | Rule | Checks |
|---|---|---|
| Silver history | `duplicate_version_keys`, `several_current_versions`, `inconsistent_periods`, `overlapping_periods` | the SCD2 rules |
| `dim_vehicle` | `active_vehicles_vs_silver_current` | active vehicles == current Silver versions |
| `fact_listing_history` | `fact_rows_vs_silver_versions`, `facts_without_vehicle` | one row per version, every row has a vehicle |

The results are stored first; when an error rule failed, the notebook then stops the run.

## Run log (`bronze/_control/pipeline_run_log`)

The mentor asked for one row per pipeline run with the record counts of every layer, and a way to find out why a
run failed. The runner (`run_pipeline_logged` in `cdc/local_pipeline.py`, functions in
`notebooks/utils/run_log.py`) **always** appends the row after the steps, also when a step fails; the error is raised
again afterwards.

| Columns | Meaning |
|---|---|
| `run_id`, `pipeline`, `started_at`, `finished_at`, `duration_seconds` | which run, when, how long |
| `status` | `SUCCEEDED`, `FAILED` or `NOTHING_TO_DO` (no new data) |
| `failed_step`, `error_message` | the step that failed and its error (first 1,000 characters) |
| `changes_read`, `watermark_before`, `watermark_after` (the Silver watermark = highest applied LSN) | what the run processed |
| `source_records`, `bronze_new_records`, `bronze_total_records` | records in the source and in Bronze |
| `silver_versions`, `silver_current`, `new_versions`, `closed_versions` | Silver after the run, and what this run changed |
| `gold_dim_rows`, `gold_active_vehicles`, `gold_fact_rows` | Gold after the run |
| `dq_rules`, `dq_failed` | rules evaluated / failed for this `run_id` in `dq_results` |

**Finding the cause of a failure.**
1. The log row says **where** the run failed (`failed_step`) and the first line of the error.
2. When the step is the DQ notebook, `dq_results` with the same `run_id` says **which rule** failed and with which
   value:

   ```sql
   SELECT r.rule_name, r.metric_value, r.threshold, r.message
   FROM run_log l JOIN dq_results r ON r.run_id = l.run_id
   WHERE l.status = 'FAILED' AND r.status = 'FAIL';
   ```

The run log and `dq_results` stay two tables on purpose. One has one row per run (what the run did), the other one
row per rule and run (whether the data are good); `run_id` connects them.

**On Databricks** (main pipeline, not built: no credits):
- the same row would come from a last Job task with "Run if: All done";
- it would read the task states of the run (Jobs API / task values) and use `{{job.run_id}}` as `run_id`.

## Looking at the tables with SQL (DBeaver + DuckDB)

The Silver, Gold, run log and DQ tables of the demos are Delta tables on the disk, not in a database. DBeaver
can query them through **DuckDB** (an embedded SQL engine that DBeaver supports and that reads Delta tables
directly, no copy):
1. create a DuckDB connection whose database is a file;
2. run [`sql/duckdb_lakehouse_views.sql`](../sql/duckdb_lakehouse_views.sql) once. It creates the views
   `cdc_*` and `inc_*` over the Delta folders. Use the Linux DBeaver inside WSL (WSLg): DuckDB on Windows cannot open Delta tables that live in WSL;
3. use the queries in [`sql/lakehouse_checks.sql`](../sql/lakehouse_checks.sql), each with its expected values:
   - the run log;
   - DQ results by `run_id`;
   - why a run failed;
   - active and sold vehicles;
   - the price history of an example listing;
   - point in time.

DuckDB is only a viewer: the pipeline does not use it.

## How to run

```bash
.venv/bin/pip install -r cdc/requirements.txt
# .env (gitignored) needs CDC_PG_USER and CDC_PG_PASSWORD for the local database
.venv/bin/python -m cdc.run_demo --days 3 --crash-test     # starts Docker if needed; writes to cdc_data/
```

For a presentation, `.venv/bin/python -m cdc.presentation` runs the same steps and prints a formatted report:
- every step and day;
- the checks and the crash test;
- a summary table;
- three real listings (price drop, sold, new) with their Silver history, Gold row and the SQL to look them up in
  the database.

The technical output goes to `cdc_data/presentation.log`.

The single steps also run on their own:
- `python -m cdc.load_initial`
- `python -m cdc.cdc_reader --snapshot`
- `python -m cdc.simulate_changes --day 1`
- `python -m cdc.cdc_reader [--crash-before-ack]`

The notebooks run unchanged on Databricks as well (`dev_mode`, `ingestion_date` widgets), once the change files
are in Bronze.

**Tests:**
- `tests/test_cdc_simulator.py`: WAL message parsing, TOAST fill, the simulator, the data split.
- `tests/test_cdc_pipeline.py`: hand-written change files. It covers every SCD2 rule, re-delivery, a partly
  applied file, a change at the snapshot LSN, two changes at the same commit time, the current-only Gold dimension and
  the diagram.
- The end-to-end test against PostgreSQL is opt-in, because it resets the demo database:
  `CDC_INTEGRATION=1 .venv/bin/python -m pytest -m cdc_integration`.

## Verified run (2026-11-27, `cdc.presentation`)

With the history fact, the DQ step and the run log, every run was `SUCCEEDED` with 7/7 rules, including both runs of
the crash test (the second one with 0 new versions). The forced DQ failure is logged as `FAILED`
(`16_scd2_dq_checks`), and `dq_results` names the rule. After day 3, Gold has 16,969 vehicles: 16,484 active and 485
sold with `is_active = false`. There are 18,948 history rows. The sold example `008f39e03ac1` keeps its 3 prices in
`fact_listing_history`.

## Earlier verified run (2026-11-24, `run_demo --days 3 --crash-test`)

After every day, `cdc/verify.py` checked:
- the **current Silver state equals the PostgreSQL table** row by row, after the same cleaning;
- the SCD2 rules hold;
- Gold holds exactly the current Silver versions;
- every listing the simulator deleted has no current version in Silver.

| Day | Changes read (I / U / D) | Listings in the source | Silver versions | Changes vs. full load |
|---|---|---|---|---|
| 0 | snapshot 16,000 | 16,000 | 16,000 | – |
| 1 | 1,127 (320 / 647 / 160) | 16,160 | 16,967 | 7.0 % |
| 2 | 1,147 (323 / 662 / 162) | 16,321 | 17,951 | 7.0 % |
| 3 | 1,160 (326 / 671 / 163) | 16,484 | 18,948 | 7.0 % |

- **Crash test on day 3:** the reader wrote the changes without confirming them, and the next read delivered the
  same 1,160 changes again. Silver applied nothing and the table stayed unchanged.
- A read with no new changes found 0 changes.
- WAL still held by the slot at the end: 34 KB.

- In the simulation, every "day" takes seconds; the logic is the same as with real days.
- After the switch to the current-only Gold (2026-11-25), the end-to-end test against PostgreSQL (2 days + crash
  test) passed again.

## In production

- **Capture:** Debezium does what `cdc_reader.py` does here, with the same slot, LSN, before/after images and
  snapshot. It publishes the events to Kafka, or on Azure to **Event Hubs** (Kafka-compatible). Databricks reads
  them with Structured Streaming (or Auto Loader from the landed files) and applies the same MERGE. Azure
  Database for PostgreSQL supports logical replication. Delta Lake Change Data Feed / Delta Live Tables
  `APPLY CHANGES … STORED AS SCD TYPE 2` give the same SCD2 result as a managed feature.
- **Operations:**
  - monitor the slot lag, so a stopped reader cannot fill the source disk;
  - use a schema registry or schema-change handling for new source columns;
  - partition the change files by date, and compact (OPTIMIZE) the Silver history.
- **Same-transaction changes:** changes inside one transaction share a commit time. The demo commits every
  change on its own. With shared times, versions of zero length would appear, and the order would come from the
  LSN.
