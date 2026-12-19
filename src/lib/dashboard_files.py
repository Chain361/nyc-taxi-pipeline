"""Publish the dashboard's summary files from Gold (Lambda), at the end of every pipeline run.

They go to a public bucket that app/streamlit_app.py reads without credentials: only trip totals belong here.
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone

import boto3

from job_utils import s3

PREFIX = "dashboard"  # of the query results in the Athena results bucket
# From the hourly table, not the view fact_zone_month: the view only exists once sql/ddl.sql has been run.
QUERY = ("SELECT year_month, {column}, taxi_type, SUM(trips) AS trips, SUM(shared_trips) AS shared_trips "
         "FROM nyc_taxi.fact_trips_hourly GROUP BY 1, 2, 3 ORDER BY 1, 2, 3")
FILES = {
    "zone_month.csv": QUERY.format(column="pickup_location_id"),
    "hour_of_day.csv": QUERY.format(column="hour(pickup_hour) AS hour_of_day"),
}


def run_query(athena, sql: str, results_bucket: str) -> str:
    """Run one query and return the key of its result CSV. The Lambda timeout bounds the wait."""
    query_id = athena.start_query_execution(
        QueryString=sql, ResultConfiguration={"OutputLocation": f"s3://{results_bucket}/{PREFIX}/"})["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            return f"{PREFIX}/{query_id}.csv"
        if status["State"] in ("FAILED", "CANCELLED"):
            raise RuntimeError(f"Athena query {query_id} {status['State']}: {status.get('StateChangeReason')}")
        time.sleep(1)


def handler(_event: dict, _context: object) -> None:
    results, public = os.environ["ATHENA_BUCKET"], os.environ["DASHBOARD_BUCKET"]
    athena = boto3.client("athena")
    # Every query first: if one fails, the published files stay as they were.
    keys = {name: run_query(athena, sql, results) for name, sql in FILES.items()}
    for name, key in keys.items():
        s3.copy_object(Bucket=public, Key=name, CopySource={"Bucket": results, "Key": key})
    updated_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    s3.put_object(Bucket=public, Key="updated.json", Body=json.dumps({"updated_at": updated_at}),
                  ContentType="application/json")
    print(f"[DASHBOARD] published {list(keys)} at {updated_at}")
