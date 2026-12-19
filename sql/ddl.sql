-- Iceberg tables trips_clean and fact_trips_hourly are created by the Glue jobs (CREATE TABLE IF NOT EXISTS).
-- This file registers the files Athena reads directly (DQ reports, zone lookup) and the monthly view over Gold.
-- Run it after the first load: the view needs fact_trips_hourly.
-- <BUCKET> is replaced by scripts/export_samples.py (or by hand in the Athena console, one statement at a time).
-- After changing a table here, DROP TABLE it first (external tables: the S3 files are kept).

-- DQ reports: JSON written by bronze_to_silver. Partition projection: no MSCK REPAIR needed.
CREATE EXTERNAL TABLE IF NOT EXISTS nyc_taxi.dq_reports (
  source_rows_footer bigint,
  read_rows bigint,
  footer_match boolean,
  missing_columns array<string>,
  rejects struct<out_of_month:bigint, dropoff_before_pickup:bigint, negative_amount:bigint, negative_distance:bigint>,
  flags struct<passenger_count_invalid:bigint, pickup_location_null:bigint, dropoff_missing:bigint, shared:bigint>,
  written_rows bigint,
  reject_rate double,
  status string,
  run_id string,
  generated_at string
)
PARTITIONED BY (year_month string, taxi_type string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://<BUCKET>/dq_reports/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.year_month.type' = 'date',
  'projection.year_month.format' = 'yyyy-MM',
  'projection.year_month.range' = '2011-01,NOW',
  'projection.year_month.interval' = '1',
  'projection.year_month.interval.unit' = 'MONTHS',
  'projection.taxi_type.type' = 'enum',
  'projection.taxi_type.values' = 'yellow,green,fhv,hvfhv',
  'storage.location.template' = 's3://<BUCKET>/dq_reports/year_month=${year_month}/taxi_type=${taxi_type}/'
);

-- Zone names: the TLC lookup CSV as downloaded by reference_files.
CREATE EXTERNAL TABLE IF NOT EXISTS nyc_taxi.dim_zone (
  location_id int,
  borough string,
  zone string,
  service_zone string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
LOCATION 's3://<BUCKET>/bronze/lookup/'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Trips per month, type and zone. Before 2019-02 Uber and Lyft trips are in fhv: hvfhv starts that month.
-- It was an Iceberg table before: that table must be dropped before this can run.
CREATE OR REPLACE VIEW nyc_taxi.fact_zone_month AS
SELECT year_month, taxi_type, pickup_location_id, SUM(trips) AS trips, SUM(shared_trips) AS shared_trips
FROM nyc_taxi.fact_trips_hourly
GROUP BY year_month, taxi_type, pickup_location_id
