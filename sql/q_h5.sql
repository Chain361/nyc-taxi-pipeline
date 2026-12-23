-- H5: leading type per pickup zone from :from_month to :to_month (all types and taxi-only).
-- Rows with null pickup_location_id (frequent in fhv) are excluded here; their count is in q_dq_summary.
WITH zone_type AS (
  SELECT pickup_location_id, taxi_type, SUM(trips) AS trips
  FROM workspace.nyc_taxi_prod.fact_zone_month
  WHERE year_month BETWEEN :from_month AND :to_month AND pickup_location_id IS NOT NULL
  GROUP BY pickup_location_id, taxi_type
),
ranked AS (
  SELECT 'all_types' AS view, *, RANK() OVER (PARTITION BY pickup_location_id ORDER BY trips DESC) AS rank
  FROM zone_type
  UNION ALL
  SELECT 'taxi_only' AS view, *, RANK() OVER (PARTITION BY pickup_location_id ORDER BY trips DESC) AS rank
  FROM zone_type WHERE taxi_type IN ('yellow', 'green')
)
SELECT r.view, r.pickup_location_id, z.borough, z.zone, r.taxi_type AS leading_type, r.trips
FROM ranked r
LEFT JOIN workspace.nyc_taxi_prod.dim_zone z ON z.location_id = r.pickup_location_id
WHERE r.rank = 1
ORDER BY r.view, z.borough, z.zone
