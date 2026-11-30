-- Checks of the demo flows in DBeaver (DuckDB connection with the views of duckdb_lakehouse_views.sql).
-- Run one query at a time (cursor in the query, Ctrl+Enter). Expected values are for a fresh run of
-- python -m cdc.presentation and python -m incremental.presentation.

-- ===================== CDC demo =====================

-- 1. The run log: one row per run (expected 6: snapshot, days 1-3, re-delivery after the crash, a forced DQ failure)
SELECT started_at, status, changes_read, new_versions, closed_versions, silver_versions,
       gold_dim_rows, gold_active_vehicles, gold_fact_rows, dq_failed, dq_rules, failed_step
FROM cdc_run_log
ORDER BY started_at;

-- 2. The data quality results of every run, linked to the run log by run_id
SELECT l.started_at, l.status, r.table_name, r.rule_name, r.metric_value, r.threshold, r.status AS rule_status
FROM cdc_run_log l
JOIN cdc_dq_results r ON r.run_id = l.run_id
ORDER BY l.started_at, r.table_name, r.rule_name;

-- 3. Why did a run fail? The step from the run log, the rule from dq_results (same run_id)
SELECT l.started_at, l.failed_step, l.error_message, r.table_name, r.rule_name, r.metric_value, r.threshold, r.message
FROM cdc_run_log l
LEFT JOIN cdc_dq_results r ON r.run_id = l.run_id AND r.status = 'FAIL'
WHERE l.status = 'FAILED'
ORDER BY l.started_at;

-- 4. Gold dim_vehicle: active vehicles (= rows in the PostgreSQL table listings) and sold ones (expected 16484 / 485)
SELECT is_active, count(*) AS vehicles
FROM cdc_dim_vehicle
WHERE vehicle_key <> -1
GROUP BY is_active;

-- 5. The price history of one listing in Gold (Ford d7a3a7b18f9c: 2000 -> 1927 -> 1822 -> 1557 -> 1360)
SELECT d.vehicle_id, d.manufacturer, d.model, d.is_active,
       f.change_op, f.price, f.previous_price, f.price_change, f.valid_from, f.valid_to, f.is_current
FROM cdc_fact_listing_history f
JOIN cdc_dim_vehicle d ON d.vehicle_key = f.vehicle_key
WHERE d.vehicle_id = 'd7a3a7b18f9c'
ORDER BY f.change_seq;

-- 6. A sold listing: still in the dimension (is_active = false), its history in the fact (008f39e03ac1)
SELECT d.vehicle_id, d.is_active, f.change_op, f.price, f.price_change, f.valid_from, f.valid_to, f.is_current
FROM cdc_fact_listing_history f
JOIN cdc_dim_vehicle d ON d.vehicle_key = f.vehicle_key
WHERE d.vehicle_id = '008f39e03ac1'
ORDER BY f.change_seq;

-- 7. The same listing in the Silver history (every version with its validity period)
SELECT vehicle_id, change_op, change_seq, price, odometer, condition, valid_from, valid_to, is_current
FROM cdc_silver_history
WHERE vehicle_id = 'd7a3a7b18f9c'
ORDER BY change_seq;

-- 8. Biggest price drops in Gold (an analysis that needs the history)
SELECT d.manufacturer, d.model, f.previous_price, f.price, f.price_change, f.valid_from
FROM cdc_fact_listing_history f
JOIN cdc_dim_vehicle d ON d.vehicle_key = f.vehicle_key
WHERE f.price_change < 0
ORDER BY f.price_change
LIMIT 10;

-- ===================== Incremental file load =====================

-- 9. The run log (expected 8: days 1-5, re-run NOTHING_TO_DO, repeated Bronze load, a forced DQ failure)
SELECT started_at, status, processed_day, watermark_before, watermark_after, bronze_new_records,
       new_versions, closed_versions, silver_versions, gold_dim_rows, gold_fact_rows, dq_failed, dq_rules, failed_step
FROM inc_run_log
ORDER BY started_at;

-- 10. The watermark table (both on the last day)
SELECT * FROM inc_watermarks ORDER BY pipeline;

-- 11. Why did a run fail?
SELECT l.started_at, l.failed_step, l.error_message, r.table_name, r.rule_name, r.metric_value, r.threshold, r.message
FROM inc_run_log l
LEFT JOIN inc_dq_results r ON r.run_id = l.run_id AND r.status = 'FAIL'
WHERE l.status = 'FAILED'
ORDER BY l.started_at;

-- 12. The price history of one listing (Chevrolet 1fed1f57e210: 15999 -> 15369 -> 13899 -> 12680)
SELECT d.vehicle_id, d.manufacturer, d.model, f.valid_from_date_key, f.change_op,
       f.price, f.previous_price, f.price_change, f.is_current
FROM inc_fact_listing_history f
JOIN inc_dim_vehicle d ON d.vehicle_key = f.vehicle_key
WHERE d.vehicle_id = '1fed1f57e210'
ORDER BY f.change_seq;

-- 13. The listings and their average price on a given day (point in time, from the history; expected on 2026-11-03:
--     64182 listings). The times are stored in UTC; DBeaver shows them in your time zone.
SELECT count(*) AS listings, round(avg(price), 2) AS avg_price
FROM inc_fact_listing_history
WHERE valid_from <= TIMESTAMPTZ '2026-11-03 12:00:00+00'
  AND (valid_to IS NULL OR valid_to > TIMESTAMPTZ '2026-11-03 12:00:00+00');
