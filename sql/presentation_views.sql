-- Ready-made views for presenting the Gold history fact and the run log (DuckDB, run AFTER
-- duckdb_lakehouse_views.sql). Run this script once; then double-click a view in DBeaver (main -> Views) and open
-- its Data tab. Every view reads the latest data of the demo flows. Numbered in the order of the presentation.

-- 1. The run log of the CDC demo: one row per run, what it did and the record counts per layer
CREATE OR REPLACE VIEW p1_run_log AS
SELECT row_number() OVER (ORDER BY started_at) AS run_no,
       strftime(started_at, '%H:%M:%S')       AS started,
       status,
       changes_read,
       new_versions,
       closed_versions,
       silver_versions,
       gold_dim_rows,
       gold_active_vehicles,
       gold_fact_rows,
       dq_rules - dq_failed || ' / ' || dq_rules AS dq_rules_passed,
       failed_step
FROM cdc_run_log;

-- 2. Why did a run fail? The step and the error from the run log, the rule from dq_results (joined by run_id)
CREATE OR REPLACE VIEW p2_failed_runs AS
SELECT strftime(l.started_at, '%H:%M:%S')                         AS started,
       l.failed_step,
       split_part(l.error_message, chr(10), 1)                    AS error,
       r.table_name || '.' || r.rule_name                         AS failed_rule,
       r.metric_value,
       r.threshold,
       r.description                                              AS rule_checks
FROM cdc_run_log l
LEFT JOIN cdc_dq_results r ON r.run_id = l.run_id AND r.status = 'FAIL'
WHERE l.status = 'FAILED';

-- 3. The data quality results of the latest successful run (every rule PASS)
CREATE OR REPLACE VIEW p3_dq_latest_run AS
SELECT r.table_name, r.rule_name, r.description, r.metric_value, r.threshold, r.status
FROM cdc_dq_results r
WHERE r.run_id = (SELECT run_id FROM cdc_run_log WHERE status = 'SUCCEEDED' ORDER BY started_at DESC LIMIT 1);

-- 4. Gold dim_vehicle: one row per vehicle, active (in the source now) and sold
CREATE OR REPLACE VIEW p4_vehicles_active_and_sold AS
SELECT CASE WHEN is_active THEN 'active (in the source)' ELSE 'sold (is_active = false)' END AS vehicles,
       count(*) AS count
FROM cdc_dim_vehicle
WHERE vehicle_key <> -1
GROUP BY ALL;

-- 5. Gold fact_listing_history: the price history of three example listings (price drops, sold, new)
CREATE OR REPLACE VIEW p5_price_history_examples AS
SELECT d.vehicle_id,
       d.manufacturer || ' ' || d.model AS vehicle,
       d.is_active,
       f.change_op,
       f.price,
       f.previous_price,
       f.price_change,
       strftime(f.valid_from, '%H:%M:%S') AS valid_from,
       coalesce(strftime(f.valid_to, '%H:%M:%S'), '-') AS valid_to,
       f.is_current
FROM cdc_fact_listing_history f
JOIN cdc_dim_vehicle d ON d.vehicle_key = f.vehicle_key
WHERE d.vehicle_id IN ('d7a3a7b18f9c', '008f39e03ac1', '016e6361e91f')
ORDER BY d.vehicle_id, f.change_seq;

-- 6. An analysis that needs the history: the biggest price drops
CREATE OR REPLACE VIEW p6_biggest_price_drops AS
SELECT d.manufacturer, d.model, f.previous_price, f.price, f.price_change
FROM cdc_fact_listing_history f
JOIN cdc_dim_vehicle d ON d.vehicle_key = f.vehicle_key
WHERE f.price_change < 0
ORDER BY f.price_change
LIMIT 10;

-- 7. The run log of the incremental file load (days, NOTHING_TO_DO, repeated day after a crash, FAILED)
CREATE OR REPLACE VIEW p7_run_log_incremental AS
SELECT row_number() OVER (ORDER BY started_at) AS run_no,
       status,
       processed_day,
       watermark_before || ' -> ' || watermark_after AS watermark,
       bronze_new_records,
       new_versions,
       closed_versions,
       silver_versions,
       gold_dim_rows,
       gold_fact_rows,
       dq_rules - dq_failed || ' / ' || dq_rules AS dq_rules_passed,
       failed_step
FROM inc_run_log;

-- 8. The incremental load: the price history of one listing by day
CREATE OR REPLACE VIEW p8_price_history_by_day AS
SELECT d.manufacturer || ' ' || d.model AS vehicle,
       strftime(f.valid_from, '%Y-%m-%d') AS valid_from,
       coalesce(strftime(f.valid_to, '%Y-%m-%d'), '-') AS valid_to,
       f.change_op, f.price, f.previous_price, f.price_change, f.is_current
FROM inc_fact_listing_history f
JOIN inc_dim_vehicle d ON d.vehicle_key = f.vehicle_key
WHERE d.vehicle_id = '1fed1f57e210'
ORDER BY f.change_seq;
