"""Silver -> Gold for one month: fact_trips_hourly, and the check that it holds what the DQ reports counted."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def fact_trips_hourly(silver: DataFrame, year_month: str) -> DataFrame:
    """Trips and shared trips per pickup hour, type and pickup zone; null zone kept as its own row (H5)."""
    return (
        silver.groupBy(F.date_trunc("hour", "pickup_datetime").alias("pickup_hour"), "taxi_type", "pickup_location_id")
        .agg(F.count(F.lit(1)).alias("trips"), F.sum(F.col("is_shared").cast("long")).alias("shared_trips"))
        .select(F.lit(year_month).alias("year_month"), "pickup_hour", "taxi_type", "pickup_location_id",
                "trips", "shared_trips")
    )


def check_against_reports(year_month: str, gold_trips: dict[str, int], written_rows: dict[str, int]) -> None:
    """Fail unless Gold has exactly the rows each given report says were written to Silver.

    Pass only types loaded now or known to be in Gold: any other report (a failed reload) says nothing about what
    Silver holds, and the planner loads such a type again.
    """
    mismatches = {t: {"gold_trips": gold_trips.get(t, 0), "written_rows": rows}
                  for t, rows in written_rows.items() if gold_trips.get(t, 0) != rows}
    if mismatches:
        raise RuntimeError(f"Gold does not match the DQ reports for {year_month}: {mismatches}")
