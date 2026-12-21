"""Silver -> Gold for one month: fact_trips_hourly. The Athena view fact_zone_month (src/lib/ddl.sql) sums it."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from job_utils import parse_args, read_json, s3
from lake import CATALOG, DATABASE, build_spark, read_silver_month, write_table
from taxi_types import TAXI_TYPES, dq_report_key, gold_pending_key


def fact_trips_hourly(silver: DataFrame, year_month: str) -> DataFrame:
    """Trips and shared trips per pickup hour, type and pickup zone; null zone kept as its own row (H5)."""
    return (
        silver.groupBy(F.date_trunc("hour", "pickup_datetime").alias("pickup_hour"), "taxi_type", "pickup_location_id")
        .agg(F.count(F.lit(1)).alias("trips"), F.sum(F.col("is_shared").cast("long")).alias("shared_trips"))
        .select(F.lit(year_month).alias("year_month"), "pickup_hour", "taxi_type", "pickup_location_id",
                "trips", "shared_trips")
    )


def check_against_dq_reports(bucket: str, year_month: str, gold_trips: dict[str, int]) -> None:
    """Fail unless Gold has exactly the rows each PASS report says were written to Silver.

    Any other report says nothing about what Silver holds: a failed reload leaves the type's earlier rows there.
    Such a type is only logged. It is not lost: its Silver run failed, and the planner loads it again until it passes.
    """
    mismatches = {}
    for taxi_type in TAXI_TYPES:
        trips = gold_trips.get(taxi_type, 0)
        try:
            report = read_json(bucket, dq_report_key(year_month, taxi_type))
        except s3.exceptions.NoSuchKey:
            report = {"status": "MISSING"}
        if report["status"] != "PASS":
            print(f"[GOLD] {year_month} {taxi_type}: {trips} trips not checked, DQ report is {report['status']}")
        elif trips != report["written_rows"]:
            mismatches[taxi_type] = {"gold_trips": trips, "written_rows": report["written_rows"]}
    if mismatches:
        raise RuntimeError(f"Gold does not match the DQ reports for {year_month}: {mismatches}")


def main() -> None:
    args = parse_args(["BUCKET", "YEAR_MONTH"])
    bucket, year_month = args["BUCKET"], args["YEAR_MONTH"]
    spark = build_spark("nyc-taxi-silver-to-gold", bucket)
    write_table(spark, fact_trips_hourly(read_silver_month(spark, year_month), year_month),
                "fact_trips_hourly", "year_month")
    written = spark.table(f"{CATALOG}.{DATABASE}.fact_trips_hourly").where(F.col("year_month") == year_month)
    trips = {r.taxi_type: r.trips for r in written.groupBy("taxi_type").agg(F.sum("trips").alias("trips")).collect()}
    check_against_dq_reports(bucket, year_month, trips)
    # Last: without this marker the planner takes the month as done.
    s3.delete_object(Bucket=bucket, Key=gold_pending_key(year_month))


if __name__ == "__main__":
    main()
