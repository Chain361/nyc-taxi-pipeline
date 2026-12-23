-- Each service type's share of trips per month, pickup borough and hour of day, from <FROM> to <TO>.
-- share_pct adds up to 100 within one month, borough and hour. A type with no trips there has no row.
-- Trips without a pickup zone (most fhv trips) are kept under borough 'Unknown'; 'N/A' is outside New York City.
-- pickup_hour is New York local time although Athena shows it as UTC: do not convert the time zone.
WITH hourly AS (
  SELECT f.year_month, COALESCE(z.borough, 'Unknown') AS pickup_borough, hour(f.pickup_hour) AS hour_of_day,
         f.taxi_type, SUM(f.trips) AS trips
  FROM nyc_taxi.fact_trips_hourly f
  LEFT JOIN nyc_taxi.dim_zone z ON z.location_id = f.pickup_location_id
  WHERE f.year_month BETWEEN '<FROM>' AND '<TO>'
  GROUP BY f.year_month, COALESCE(z.borough, 'Unknown'), hour(f.pickup_hour), f.taxi_type
)
SELECT year_month, pickup_borough, hour_of_day, taxi_type, trips,
       ROUND(100.0 * trips / SUM(trips) OVER (PARTITION BY year_month, pickup_borough, hour_of_day), 2) AS share_pct
FROM hourly
ORDER BY year_month, pickup_borough, hour_of_day, trips DESC
