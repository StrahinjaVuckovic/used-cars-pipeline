-- DuckDB views over the Delta tables of the two local demo flows (CDC and incremental file load), for looking at them
-- with SQL in DBeaver: DuckDB reads the Delta tables directly from the disk (no copy). Run this script ONCE in a
-- DuckDB connection whose database is a file (the views are stored in it); every query then reads the latest data.
--
-- Use DBeaver INSIDE WSL (Linux DBeaver, shown as a normal window through WSLg), with Linux paths as below.
-- A Windows DBeaver does not work: the Delta extension of DuckDB on Windows cannot open files in WSL
-- (\\wsl.localhost\... or a mapped drive -> "ObjectStoreError: Unable to recognise URL file://wsl.localhost/...").
-- If your project is somewhere else, replace the prefix /home/strahinjavuckovic/used-cars-pipeline everywhere.
-- Run a demo first (python -m cdc.presentation / python -m incremental.presentation), otherwise the tables do not exist.

INSTALL delta;
LOAD delta;

-- ---------- CDC demo (cdc_data/) ----------
CREATE OR REPLACE VIEW cdc_run_log AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/cdc_data/bronze/_control/pipeline_run_log');

CREATE OR REPLACE VIEW cdc_dq_results AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/cdc_data/silver/dq_results');

CREATE OR REPLACE VIEW cdc_silver_history AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/cdc_data/silver/vehicle_listings_cdc');

CREATE OR REPLACE VIEW cdc_dim_vehicle AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/cdc_data/gold/cdc/dim_vehicle');

CREATE OR REPLACE VIEW cdc_fact_listing_history AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/cdc_data/gold/cdc/fact_listing_history');

-- ---------- Incremental file load (incremental_data/) ----------
CREATE OR REPLACE VIEW inc_run_log AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/incremental_data/bronze/_control/pipeline_run_log');

CREATE OR REPLACE VIEW inc_watermarks AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/incremental_data/bronze/_control/watermarks');

CREATE OR REPLACE VIEW inc_dq_results AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/incremental_data/silver/dq_results');

CREATE OR REPLACE VIEW inc_silver_history AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/incremental_data/silver/vehicle_listings_history');

CREATE OR REPLACE VIEW inc_dim_vehicle AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/incremental_data/gold/incremental/dim_vehicle');

CREATE OR REPLACE VIEW inc_fact_listing_history AS
SELECT * FROM delta_scan('/home/strahinjavuckovic/used-cars-pipeline/incremental_data/gold/incremental/fact_listing_history');
