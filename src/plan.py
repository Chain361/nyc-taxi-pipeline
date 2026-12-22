"""First task of the job: create the tables, then list the months and types that have a source file but are not loaded.

Job parameters, all optional:
  start_month=2024-01 end_month=2024-06  only what is missing in the range (default: the last 12 months)
  months=2024-05,2024-06                 reload exactly these months, loaded or not
  taxi_types=fhv                         with either form (default: all types)
Task value `months`: [{"year_month": "2026-10", "taxi_types": "yellow,green,hvfhv"}], one load_month run each.
"""
from __future__ import annotations

import argparse
from datetime import date

import urllib3

from taxi_types import TAXI_TYPES, month_bounds, tlc_url

LOOKBACK_MONTHS = 12
KNOWN_FILE = tlc_url("yellow", "2024-01")

# Keeps the method (HEAD) across redirects; raises after the last retry.
http = urllib3.PoolManager(
    retries=urllib3.Retry(4, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504)), timeout=30)


def source_exists(url: str) -> bool:
    status = http.request("HEAD", url, redirect=True).status
    if status in (403, 404):  # TLC answers 403 for a file that is not published
        return False
    if status != 200:
        raise OSError(f"HTTP {status} for {url}")
    return True


def normalize(year_month: str) -> str:
    """Validate; '2024-5' -> '2024-05'."""
    return month_bounds(year_month)[0].strftime("%Y-%m")


def month_range(start: str, end: str) -> list[str]:
    months = []
    while start <= end:
        months.append(start)
        start = month_bounds(start)[1].strftime("%Y-%m")
    return months


def default_start(today: date) -> str:
    index = today.year * 12 + today.month - 1 - LOOKBACK_MONTHS
    return f"{index // 12:04d}-{index % 12 + 1:02d}"


def plan(event: dict, loaded: set[tuple[str, str]]) -> list[dict]:
    """`loaded` holds the (month, type) pairs that are in Gold."""
    unknown = set(event) - {"months", "start_month", "end_month", "taxi_types"}
    if unknown or ("months" in event and len(event.keys() - {"taxi_types"}) > 1):
        raise ValueError(f"Use either months or start_month/end_month, plus taxi_types; got {sorted(event)}")
    taxi_types = list(dict.fromkeys(event.get("taxi_types", TAXI_TYPES)))
    if not taxi_types or not set(taxi_types) <= set(TAXI_TYPES):
        raise ValueError(f"taxi_types must be among {TAXI_TYPES}; got {taxi_types}")

    reload = "months" in event
    if reload:
        months = list(dict.fromkeys(normalize(m) for m in event["months"]))
    else:
        today = date.today()
        start = normalize(event.get("start_month", default_start(today)))
        end = normalize(event.get("end_month", today.strftime("%Y-%m")))
        if start > end:
            raise ValueError(f"start_month {start} is after end_month {end}")
        months = month_range(start, end)

    work, unpublished = [], []
    for year_month in months:
        todo = [t for t in taxi_types if reload or (year_month, t) not in loaded]
        found = [t for t in todo if source_exists(tlc_url(t, year_month))]
        unpublished += [f"{year_month}/{t}" for t in todo if t not in found]
        if found:
            work.append({"year_month": year_month, "taxi_types": found})

    # A blocked client also gets 403, which would look like "nothing published" and end as a successful run.
    if unpublished and not source_exists(KNOWN_FILE):
        raise OSError(f"{KNOWN_FILE} is not reachable: TLC is refusing requests, not missing files")
    print(f"[PLAN] work={work} no_source_file={unpublished}")
    without_files = set(months) - {w["year_month"] for w in work}
    if reload and without_files:
        raise ValueError(f"No source file for requested months {sorted(without_files)}")
    return work


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema"):
        parser.add_argument(f"--{name}", required=True)
    for name in ("start_month", "end_month", "months", "taxi_types"):
        parser.add_argument(f"--{name}", default="")
    args = vars(parser.parse_args())
    event = {k: v for k, v in args.items() if v and k not in ("catalog", "schema")}
    event.update({k: [x.strip() for x in event[k].split(",")] for k in ("months", "taxi_types") if k in event})

    from databricks.sdk.runtime import dbutils

    from lake import VOLUME, create_tables, get_spark

    spark, schema = get_spark(), f"{args['catalog']}.{args['schema']}"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema}.{VOLUME}")
    create_tables(spark, schema)
    done = spark.sql(f"SELECT year_month, taxi_type FROM {schema}.dq_reports WHERE status = 'PASS' AND in_gold")
    work = plan(event, {(r["year_month"], r["taxi_type"]) for r in done.collect()})
    dbutils.jobs.taskValues.set(key="months", value=[{**w, "taxi_types": ",".join(w["taxi_types"])} for w in work])


if __name__ == "__main__":
    main()
