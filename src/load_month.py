"""Load one month: TLC file -> volume -> trips_clean -> fact_trips_hourly.

A month and type counts as loaded only once its report has in_gold = true, which is the last thing written. A run that
dies anywhere before that is loaded again by the next one.
"""
from __future__ import annotations

import argparse
import json
import os
import urllib.request

import pyarrow.parquet as pq
from pyspark.sql import SparkSession

from bronze_to_silver import process_type
from lake import VOLUME, get_spark, month_filter, replace_rows, save_report
from silver_to_gold import check_against_reports, fact_trips_hourly
from taxi_types import TAXI_TYPES, bronze_prefix, month_bounds, tlc_file_name, tlc_url


def fetch(url: str, path: str) -> None:
    """Download url to path unless a copy of the same size is there. A failed download is deleted and raises."""
    with urllib.request.urlopen(url, timeout=60) as response:
        length = response.headers.get("Content-Length")
        expected = int(length) if length else None  # unknown size: always download, never trust the copy
        if os.path.exists(path) and os.path.getsize(path) == expected:
            print(f"[SKIP] {path} ({expected} bytes)")
            return
        os.makedirs(os.path.dirname(path), exist_ok=True)
        actual = 0
        try:
            with open(path, "wb") as out:
                while chunk := response.read(8 * 1024 * 1024):
                    out.write(chunk)
                    actual += len(chunk)
            if expected is not None and actual != expected:
                raise OSError(f"Truncated download {url}: {actual} of {expected} bytes")
        except Exception:
            os.remove(path)
            raise
    print(f"[OK] {url} -> {path} ({actual} bytes)")


def build_gold(spark: SparkSession, schema: str, year_month: str, loaded: list[str]) -> None:
    """Rebuild the month from Silver, check it against the reports, then mark the loaded types as done."""
    month = month_filter(year_month)
    silver = spark.table(f"{schema}.trips_clean").where(month)
    replace_rows(fact_trips_hourly(silver, year_month), f"{schema}.fact_trips_hourly", month)
    totals = spark.sql(f"""SELECT taxi_type, SUM(trips) AS trips FROM {schema}.fact_trips_hourly
                           WHERE {month} GROUP BY taxi_type""")
    reports = spark.table(f"{schema}.dq_reports").where(month).collect()
    check_against_reports(year_month, {r["taxi_type"]: r["trips"] for r in totals.collect()},
                          {r["taxi_type"]: r["written_rows"] for r in reports
                           if r["taxi_type"] in loaded or r["in_gold"]})
    types = ", ".join(f"'{t}'" for t in loaded)
    spark.sql(f"UPDATE {schema}.dq_reports SET in_gold = true WHERE {month} AND taxi_type IN ({types})")


def load(spark: SparkSession, schema: str, files: str, year_month: str, taxi_types: list[str],
         max_reject_rate: float, run_id: str) -> None:
    loaded, failed = [], []
    for taxi_type in taxi_types:
        path = f"{files}/{bronze_prefix(taxi_type, year_month)}{tlc_file_name(taxi_type, year_month)}"
        fetch(tlc_url(taxi_type, year_month), path)
        clean, report = process_type(spark, path, taxi_type, year_month, pq.read_metadata(path).num_rows,
                                     max_reject_rate, run_id)
        print(f"[DQ] {json.dumps(report, default=str)}")
        # Before the Silver write: from here until build_gold finishes the type counts as not loaded.
        save_report(spark, schema, {**report, "in_gold": False})
        if report["status"] == "PASS":
            replace_rows(clean, f"{schema}.trips_clean", month_filter(year_month, taxi_type))
            loaded.append(taxi_type)
        else:
            failed.append(taxi_type)
    if loaded:
        build_gold(spark, schema, year_month, loaded)
    if failed:
        raise RuntimeError(f"DQ FAIL for {year_month}: {failed} not written; loaded: {loaded}")
    print(f"[DONE] {year_month} {loaded}")


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("catalog", "schema", "year-month", "taxi-types", "max-reject-rate", "run-id"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()
    year_month = month_bounds(args.year_month)[0].strftime("%Y-%m")
    taxi_types = args.taxi_types.split(",")
    if not set(taxi_types) <= set(TAXI_TYPES):
        raise ValueError(f"taxi types must be among {TAXI_TYPES}; got {taxi_types}")
    load(get_spark(), f"{args.catalog}.{args.schema}", f"/Volumes/{args.catalog}/{args.schema}/{VOLUME}", year_month,
         taxi_types, float(args.max_reject_rate), args.run_id)


if __name__ == "__main__":
    main()
