"""Spark session + Iceberg table read/write."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from taxi_types import month_bounds

CATALOG = "glue"
DATABASE = "nyc_taxi"


def build_spark(app_name: str, bucket: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", f"s3://{bucket}/warehouse/")
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
        .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
        .getOrCreate()
    )


def _table(name: str) -> str:
    return f"{CATALOG}.{DATABASE}.{name}"


def _ensure_iceberg_table(spark: SparkSession, df: DataFrame, name: str, partition_sql: str | None) -> None:
    columns = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in df.schema.fields)
    partitioned = f"PARTITIONED BY ({partition_sql})" if partition_sql else ""
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {_table(name)} ({columns}) USING iceberg {partitioned} "
        "TBLPROPERTIES ('format-version'='2', 'commit.retry.num-retries'='10')"
    )


def write_table(spark: SparkSession, df: DataFrame, name: str, partition_sql: str | None = None) -> None:
    """Idempotently and atomically replace only the partitions present in df (the whole table if unpartitioned)."""
    _ensure_iceberg_table(spark, df, name, partition_sql)
    df.writeTo(_table(name)).overwritePartitions()


def read_silver_month(spark: SparkSession, year_month: str) -> DataFrame:
    start, end = month_bounds(year_month)
    return spark.table(_table("trips_clean")).where(
        (F.col("pickup_datetime") >= F.lit(start)) & (F.col("pickup_datetime") < F.lit(end)))
