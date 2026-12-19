"""First step of the state machine (Lambda): list the months and taxi types that have a source file but are not loaded.

Input, all keys optional:
  {"start_month": "2024-01", "end_month": "2024-06"}  only what is missing in the range (default: last 12 months)
  {"months": ["2024-05"]}                             reload exactly these months, loaded or not
  "taxi_types": ["fhv"]                               with either form (default: all types)
Output: {"months": [{"year_month": "2026-10", "taxi_types": ["yellow", "green", "hvfhv"]}]}
"""
from __future__ import annotations

import os
from datetime import date

import urllib3

from job_utils import read_json, s3, s3_size
from taxi_types import TAXI_TYPES, dq_report_key, gold_pending_key, month_bounds, tlc_url

LOOKBACK_MONTHS = 12
KNOWN_FILE = tlc_url("yellow", "2024-01")

# In the Lambda runtime (requests is not). Keeps the method (HEAD) across redirects; raises after the last retry.
http = urllib3.PoolManager(
    retries=urllib3.Retry(4, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504)), timeout=30)


def source_exists(url: str) -> bool:
    status = http.request("HEAD", url, redirect=True).status
    if status in (403, 404):  # TLC answers 403 for a file that is not published
        return False
    if status != 200:
        raise OSError(f"HTTP {status} for {url}")
    return True


def is_loaded(bucket: str, year_month: str, taxi_type: str) -> bool:
    try:
        return read_json(bucket, dq_report_key(year_month, taxi_type))["status"] == "PASS"
    except s3.exceptions.NoSuchKey:
        return False


def gold_pending(bucket: str, year_month: str) -> bool:
    """Silver was written but Gold did not finish, so a PASS report does not mean the month is done."""
    return s3_size(bucket, gold_pending_key(year_month)) is not None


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


def plan(bucket: str, event: dict) -> list[dict]:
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
        redo = reload or gold_pending(bucket, year_month)
        todo = [t for t in taxi_types if redo or not is_loaded(bucket, year_month, t)]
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


def handler(event: dict, _context: object) -> dict:
    return {"months": plan(os.environ["BUCKET"], event)}
