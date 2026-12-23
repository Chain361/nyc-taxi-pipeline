-- Trips by hour of day from :from_month to :to_month, all pickup zones.
-- pickup_hour is New York local time although it is stored as UTC: do not convert the time zone.
SELECT hour(pickup_hour) AS hour_of_day,
       SUM(trips) AS all_types,
       SUM(CASE WHEN taxi_type = 'yellow' THEN trips END) AS yellow_trips,
       SUM(CASE WHEN taxi_type = 'green' THEN trips END) AS green_trips,
       SUM(CASE WHEN taxi_type = 'fhv' THEN trips END) AS fhv_trips,
       SUM(CASE WHEN taxi_type = 'hvfhv' THEN trips END) AS hvfhv_trips
FROM workspace.nyc_taxi_prod.fact_trips_hourly
WHERE year_month BETWEEN :from_month AND :to_month
GROUP BY hour(pickup_hour)
ORDER BY hour_of_day
