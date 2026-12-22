"""The pipeline's Delta tables in Unity Catalog and how they are written. `schema` is always `catalog.schema`."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from taxi_types import CANONICAL_COLUMNS

VOLUME = "lake"  # raw TLC files, unchanged; it and the schema are declared in databricks.yml

# A column added here is added to the existing table on the next run (null in older rows).
TABLES = {
    "trips_clean": {
        "year_month": "string", "taxi_type": "string", **CANONICAL_COLUMNS,
        "is_shared": "boolean", "source_file": "string", "ingested_at": "timestamp",
    },
    "fact_trips_hourly": {
        "year_month": "string", "pickup_hour": "timestamp", "taxi_type": "string", "pickup_location_id": "int",
        "trips": "bigint", "shared_trips": "bigint",
    },
    # One row per month and type: the last check, and what it takes to repeat it (raw file, code, reject limit).
    # in_gold turns true when Gold holds the rows it counted.
    "dq_reports": {
        "year_month": "string", "taxi_type": "string", "status": "string", "in_gold": "boolean",
        "source_rows_footer": "bigint", "read_rows": "bigint", "footer_match": "boolean",
        "missing_columns": "array<string>", "rejects": "map<string,bigint>", "flags": "map<string,bigint>",
        "written_rows": "bigint", "reject_rate": "double", "max_reject_rate": "double",
        "source_file": "string", "source_sha256": "string", "code_version": "string",
        "run_id": "string", "generated_at": "timestamp",
    },
    "dim_zone": {"location_id": "int", "borough": "string", "zone": "string", "service_zone": "string"},
}
CLUSTER_BY = {"trips_clean": "year_month, taxi_type", "fact_trips_hourly": "year_month, taxi_type"}


def get_spark() -> SparkSession:
    spark = SparkSession.builder.getOrCreate()
    # Timestamps hold New York clock time stored as UTC: any other session zone could shift the hour.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def create_tables(spark: SparkSession, schema: str) -> None:
    for name, columns in TABLES.items():
        cluster = f" CLUSTER BY ({CLUSTER_BY[name]})" if name in CLUSTER_BY else ""
        body = ", ".join(f"{column} {sql_type}" for column, sql_type in columns.items())
        spark.sql(f"CREATE TABLE IF NOT EXISTS {schema}.{name} ({body}) USING delta{cluster}")
        existing = spark.table(f"{schema}.{name}").columns
        added = [f"{column} {sql_type}" for column, sql_type in columns.items() if column not in existing]
        if added:
            spark.sql(f"ALTER TABLE {schema}.{name} ADD COLUMNS ({', '.join(added)})")
    # Before 2019-02 Uber and Lyft trips are in fhv: hvfhv starts that month.
    spark.sql(f"""CREATE OR REPLACE VIEW {schema}.fact_zone_month AS
        SELECT year_month, taxi_type, pickup_location_id, SUM(trips) AS trips, SUM(shared_trips) AS shared_trips
        FROM {schema}.fact_trips_hourly GROUP BY year_month, taxi_type, pickup_location_id""")


def month_filter(year_month: str, taxi_type: str | None = None) -> str:
    return f"year_month = '{year_month}'" + (f" AND taxi_type = '{taxi_type}'" if taxi_type else "")


def replace_rows(df: DataFrame, table: str, where: str) -> None:
    """Atomically replace the rows matching `where` with df, so a rerun gives the same table."""
    df.write.format("delta").mode("overwrite").option("replaceWhere", where).saveAsTable(table)


def save_report(spark: SparkSession, schema: str, report: dict) -> None:
    columns = TABLES["dq_reports"]
    row = spark.createDataFrame([tuple(report[c] for c in columns)], ", ".join(f"{c} {t}" for c, t in columns.items()))
    replace_rows(row, f"{schema}.dq_reports", month_filter(report["year_month"], report["taxi_type"]))
