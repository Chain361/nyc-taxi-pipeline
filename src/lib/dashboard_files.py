"""Register the Athena tables in ddl.sql, then publish the dashboard's summary files from Gold (Lambda).

Runs at the end of every pipeline run, also when there was nothing to load.

They go to a public bucket that app/streamlit_app.py reads without credentials: only trip totals belong here.
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3

from job_utils import s3

PREFIX = "dashboard"  # of the query results in the Athena results bucket
DDL = Path(__file__).with_name("ddl.sql")
# External tables in ddl.sql: dropped first so they pick up changes there. The S3 files are kept.
EXTERNAL_TABLES = ("dq_reports", "dim_zone")
# From the hourly table, not the view fact_zone_month, so these do not depend on the DDL step.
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


def ddl_statements(bucket: str) -> list[str]:
    """DROP for each external table, then every statement of ddl.sql (Athena runs one at a time, no comments)."""
    code = "\n".join(line for line in DDL.read_text().splitlines() if not line.lstrip().startswith("--"))
    statements = [s.strip() for s in code.replace("<BUCKET>", bucket).split(";") if s.strip()]
    return [f"DROP TABLE IF EXISTS nyc_taxi.{table}" for table in EXTERNAL_TABLES] + statements


def handler(_event: dict, _context: object) -> None:
    results, public = os.environ["ATHENA_BUCKET"], os.environ["DASHBOARD_BUCKET"]
    athena = boto3.client("athena")
    for sql in ddl_statements(os.environ["BUCKET"]):
        run_query(athena, sql, results)
    # Every query first: if one fails, the published files stay as they were.
    keys = {name: run_query(athena, sql, results) for name, sql in FILES.items()}
    for name, key in keys.items():
        s3.copy_object(Bucket=public, Key=name, CopySource={"Bucket": results, "Key": key})
    updated_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    s3.put_object(Bucket=public, Key="updated.json", Body=json.dumps({"updated_at": updated_at}),
                  ContentType="application/json")
    print(f"[DASHBOARD] published {list(keys)} at {updated_at}")
