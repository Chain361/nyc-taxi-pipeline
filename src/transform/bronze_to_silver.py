"""Bronze -> Silver for one month: per-type canonical cast, month filter, DQ rejects/flags, DQ report."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from job_utils import parse_args, parse_taxi_types, read_json, write_json
from lake import build_spark, write_table
from taxi_types import (
    CANONICAL_COLUMNS,
    DROPOFF_PLACEHOLDER,
    FLAG_RULES,
    NEGATIVE_AMOUNT_COLUMNS,
    OPTIONAL_COLUMNS,
    REJECT_RULES,
    SHARED_FLAG,
    bronze_prefix,
    dq_report_key,
    gold_pending_key,
    manifest_key,
    missing_columns,
    month_bounds,
    resolve_columns,
    rule_applies,
)


def to_canonical(raw: DataFrame, taxi_type: str, source_file: str) -> DataFrame:
    """Select/cast to the canonical Silver schema; unmapped columns and placeholder dropoffs become null."""
    print(f"[COLUMNS] {taxi_type} {source_file}: {raw.columns}")
    resolved = resolve_columns(taxi_type, raw.columns)
    columns = [
        (F.col(src) if src else F.lit(None)).cast(spark_type).alias(canon)
        for canon, spark_type in CANONICAL_COLUMNS.items()
        for src in [resolved[canon]]
    ]
    return raw.select(
        F.lit(taxi_type).alias("taxi_type"),
        *columns,
        shared_expr(taxi_type, raw.columns).alias("is_shared"),
        F.lit(source_file).alias("source_file"),
        F.current_timestamp().alias("ingested_at"),
    ).withColumn("dropoff_datetime", F.when(F.col("dropoff_datetime") != F.lit(DROPOFF_PLACEHOLDER),
                                            F.col("dropoff_datetime")))


def shared_expr(taxi_type: str, file_columns: list[str]) -> Column:
    by_lower = {c.lower(): c for c in file_columns}
    column, values = SHARED_FLAG.get(taxi_type, (None, ()))
    src = by_lower.get(column.lower()) if column else None
    if src is None:
        return F.lit(False)
    return F.coalesce(F.upper(F.trim(F.col(src).cast("string"))).isin(*values), F.lit(False))


def reject_conditions(taxi_type: str, year_month: str) -> dict[str, Column]:
    """Applicable reject rules -> boolean column (True = reject). Null-safe."""
    start, end = month_bounds(year_month)
    pickup, dropoff = F.col("pickup_datetime"), F.col("dropoff_datetime")
    ends_before_start = dropoff <= pickup
    if start.month == 11:
        # TLC times are New York local time without an offset. Clocks go back 02:00 -> 01:00 on the first Sunday of
        # November, so a valid trip can end "before" it starts when both times are in that repeated hour.
        # ponytail: genuinely bad rows inside that one hour are kept too; the file has no offset to tell them apart.
        repeated = start + timedelta(days=(6 - start.weekday()) % 7, hours=1)
        repeated_end = repeated + timedelta(hours=1)
        ends_before_start &= ~((dropoff >= F.lit(repeated)) & (pickup < F.lit(repeated_end)))
    rules = {  # lambdas: only applicable rules are built (fhv has no amount columns)
        "out_of_month": lambda: F.coalesce(~((pickup >= F.lit(start)) & (pickup < F.lit(end))), F.lit(True)),
        "dropoff_before_pickup": lambda: F.coalesce(ends_before_start, F.lit(False)),
        "negative_amount": lambda: F.coalesce(
            reduce(Column.__or__, [F.col(c) < 0 for c in NEGATIVE_AMOUNT_COLUMNS[taxi_type]]), F.lit(False)),
        "negative_distance": lambda: F.coalesce(F.col("trip_distance") < 0, F.lit(False)),
    }
    return {name: rules[name]() for name in REJECT_RULES if rule_applies(name, taxi_type)}


def flag_conditions(taxi_type: str) -> dict[str, Column]:
    rules = {
        "passenger_count_invalid": F.coalesce(F.col("passenger_count") <= 0, F.lit(True)),
        "pickup_location_null": F.col("pickup_location_id").isNull(),
        "dropoff_missing": F.col("dropoff_datetime").isNull(),
        "shared": F.col("is_shared"),
    }
    return {name: rules[name] for name in FLAG_RULES if rule_applies(name, taxi_type)}


def count_rules(df: DataFrame, rejects: dict[str, Column], flags: dict[str, Column]) -> dict[str, int]:
    """One pass: total rows, rows per rule, and rows kept (no reject rule hit)."""
    any_reject = reduce(Column.__or__, rejects.values())
    aggs = [F.count(F.lit(1)).alias("read_rows"), F.sum((~any_reject).cast("long")).alias("written_rows")]
    aggs += [F.sum(cond.cast("long")).alias(f"r_{name}") for name, cond in rejects.items()]
    aggs += [F.sum(cond.cast("long")).alias(f"f_{name}") for name, cond in flags.items()]
    row = df.agg(*aggs).first().asDict()
    return {k: int(v or 0) for k, v in row.items()}


def build_report(taxi_type: str, year_month: str, footer_rows: int, counts: dict[str, int],
                 missing: list[str], max_reject_rate: float, run_id: str) -> dict:
    read_rows, written_rows = counts["read_rows"], counts["written_rows"]
    reject_rate = (read_rows - written_rows) / read_rows if read_rows else 1.0
    footer_match = read_rows == footer_rows
    passed = (footer_match and set(missing) <= set(OPTIONAL_COLUMNS)
              and written_rows > 0 and reject_rate <= max_reject_rate)
    return {
        "year_month": year_month,
        "taxi_type": taxi_type,
        "source_rows_footer": footer_rows,
        "read_rows": read_rows,
        "footer_match": footer_match,
        "missing_columns": missing,
        "rejects": {r: counts.get(f"r_{r}") for r in REJECT_RULES},
        "flags": {f: counts.get(f"f_{f}") for f in FLAG_RULES},
        "written_rows": written_rows,
        "reject_rate": round(reject_rate, 6),
        "status": "PASS" if passed else "FAIL",
        "run_id": run_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }


def process_type(spark: SparkSession, bucket: str, taxi_type: str, year_month: str, footer_rows: int,
                 max_reject_rate: float, run_id: str) -> tuple[DataFrame, dict]:
    path = f"s3://{bucket}/{bronze_prefix(taxi_type, year_month)}"
    raw = spark.read.parquet(path)
    canonical = to_canonical(raw, taxi_type, path)
    rejects = reject_conditions(taxi_type, year_month)
    report = build_report(taxi_type, year_month, footer_rows,
                          count_rules(canonical, rejects, flag_conditions(taxi_type)),
                          missing_columns(taxi_type, raw.columns), max_reject_rate, run_id)
    clean = canonical.where(~reduce(Column.__or__, rejects.values()))
    return clean, report


def main() -> None:
    args = parse_args(["BUCKET", "YEAR_MONTH", "TAXI_TYPES"],
                      {"MAX_REJECT_RATE": "0.10", "JOB_RUN_ID": "local"})
    bucket, year_month = args["BUCKET"], args["YEAR_MONTH"]
    spark = build_spark("nyc-taxi-bronze-to-silver", bucket)

    failed = []
    for taxi_type in parse_taxi_types(args["TAXI_TYPES"]):
        footer_rows = read_json(bucket, manifest_key(year_month, taxi_type))["num_rows"]
        clean, report = process_type(spark, bucket, taxi_type, year_month, footer_rows,
                                     float(args["MAX_REJECT_RATE"]), args["JOB_RUN_ID"])
        print(f"[DQ] {json.dumps(report)}")
        if report["status"] == "PASS":
            # The planner skips types with a PASS report, so the report must come after the write, and Gold must be
            # known to be behind before it: silver_to_gold deletes this marker.
            write_json(bucket, gold_pending_key(year_month), {"run_id": args["JOB_RUN_ID"]})
            write_table(spark, clean, "trips_clean", "months(pickup_datetime), taxi_type")
        else:
            failed.append(taxi_type)
        write_json(bucket, dq_report_key(year_month, taxi_type), report)
    if failed:
        raise RuntimeError(f"DQ FAIL for {year_month}: {failed} not written to Silver; the other types were")


if __name__ == "__main__":
    main()
