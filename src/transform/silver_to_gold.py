"""Silver -> Gold for one month: fact_zone_month(year_month, taxi_type, pickup_location_id, trips, shared_trips)."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from job_utils import parse_args, s3
from lake import build_spark, read_silver_month, write_table
from taxi_types import gold_pending_key


def fact_zone_month(silver: DataFrame, year_month: str) -> DataFrame:
    """Trips (H1-H5) and shared trips (H3) per type and pickup zone; null zone kept as its own row (H5)."""
    return (
        silver.groupBy("taxi_type", "pickup_location_id")
        .agg(F.count(F.lit(1)).alias("trips"), F.sum(F.col("is_shared").cast("long")).alias("shared_trips"))
        .select(F.lit(year_month).alias("year_month"), "taxi_type", "pickup_location_id", "trips", "shared_trips")
    )


def main() -> None:
    args = parse_args(["BUCKET", "YEAR_MONTH"])
    bucket, year_month = args["BUCKET"], args["YEAR_MONTH"]
    spark = build_spark("nyc-taxi-silver-to-gold", bucket)
    silver = read_silver_month(spark, year_month)
    write_table(spark, fact_zone_month(silver, year_month), "fact_zone_month", "year_month")
    s3.delete_object(Bucket=bucket, Key=gold_pending_key(year_month))


if __name__ == "__main__":
    main()
