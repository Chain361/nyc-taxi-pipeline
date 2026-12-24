"""Last task of the job: write the dashboard's summary files from Gold, also when there was nothing to load.

.github/workflows/dashboard.yml copies them to a public branch: only trip totals belong here.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from lake import VOLUME, get_spark

QUERIES = {
    "borough_hour.csv": """
        SELECT year_month,
               CASE z.borough WHEN 'EWR' THEN 'Newark Airport' WHEN 'N/A' THEN 'Outside NYC'
                              ELSE COALESCE(z.borough, 'Unknown') END AS borough,
               hour(pickup_hour) AS hour_of_day, taxi_type, SUM(trips) AS trips
        FROM {schema}.fact_trips_hourly f LEFT JOIN {schema}.dim_zone z ON z.location_id = f.pickup_location_id
        GROUP BY ALL ORDER BY 1, 2, 3, 4""",
    "zone_month.csv": """
        SELECT year_month, pickup_location_id, taxi_type, SUM(trips) AS trips, SUM(shared_trips) AS shared_trips
        FROM {schema}.fact_trips_hourly GROUP BY ALL ORDER BY 1, 2, 3""",
    # Read only by the dashboard on main. Remove it once Streamlit Cloud runs the databricks branch.
    "hour_of_day.csv": """
        SELECT year_month, hour(pickup_hour) AS hour_of_day, taxi_type, SUM(trips) AS trips,
               SUM(shared_trips) AS shared_trips
        FROM {schema}.fact_trips_hourly GROUP BY ALL ORDER BY 1, 2, 3""",
}


def publish(spark: SparkSession, schema: str, folder: str) -> None:
    # Every query first: if one fails, the files stay as they were.
    csvs = {name: spark.sql(query.format(schema=schema)).collect() for name, query in QUERIES.items()}
    os.makedirs(folder, exist_ok=True)
    for name, rows in csvs.items():
        with open(f"{folder}/{name}", "w", encoding="utf-8") as f:
            f.write(",".join(rows[0].__fields__) + "\n")
            f.writelines(",".join("" if v is None else str(v) for v in row) + "\n" for row in rows)
    with open(f"{folder}/updated.json", "w", encoding="utf-8") as f:
        json.dump({"updated_at": datetime.now(UTC).isoformat(timespec="seconds")}, f)
    print(f"[PUBLISH] {({name: len(rows) for name, rows in csvs.items()})} -> {folder}")


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()
    publish(get_spark(), f"{args.catalog}.{args.schema}",
            f"/Volumes/{args.catalog}/{args.schema}/{VOLUME}/dashboard")


if __name__ == "__main__":
    main()
