"""DQ rules, the Silver job, Iceberg writes and the Gold aggregate on a local Spark.

Needs requirements-spark.txt + Java (skipped without pyspark); the first run downloads the Iceberg jar.
"""
from datetime import datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402
from pyspark.sql.utils import AnalysisException  # noqa: E402

import bronze_to_silver  # noqa: E402
import lake  # noqa: E402
import silver_to_gold  # noqa: E402
from bronze_to_silver import build_report, count_rules, flag_conditions, reject_conditions, to_canonical  # noqa: E402
from taxi_types import COLUMN_MAP, dq_report_key, gold_pending_key, missing_columns  # noqa: E402

pytestmark = pytest.mark.spark

SCHEMA = T.StructType([
    T.StructField("taxi_type", T.StringType()),
    T.StructField("pickup_datetime", T.TimestampType()),
    T.StructField("dropoff_datetime", T.TimestampType()),
    T.StructField("pickup_location_id", T.IntegerType()),
    T.StructField("passenger_count", T.IntegerType()),
    T.StructField("trip_distance", T.DoubleType()),
    T.StructField("fare_amount", T.DoubleType()),
    T.StructField("total_amount", T.DoubleType()),
    T.StructField("is_shared", T.BooleanType()),
])
FEB = datetime(2024, 2, 10, 10, 0)
FEB_15 = datetime(2024, 2, 10, 10, 15)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    # Same Iceberg version as Glue 4.0; lake.CATALOG points to a temp folder instead of the Glue Data Catalog.
    catalog = f"spark.sql.catalog.{lake.CATALOG}"
    session = (SparkSession.builder.master("local[1]").appName("tests")
               .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
               .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.0.0")
               .config("spark.sql.extensions",
                       "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
               .config(catalog, "org.apache.iceberg.spark.SparkCatalog").config(f"{catalog}.type", "hadoop")
               .config(f"{catalog}.warehouse", str(tmp_path_factory.mktemp("warehouse"))).getOrCreate())
    yield session
    session.stop()


def row(**overrides):
    base = {"taxi_type": "yellow", "pickup_datetime": FEB, "dropoff_datetime": FEB_15, "pickup_location_id": 5,
            "passenger_count": 1, "trip_distance": 2.0, "fare_amount": 10.0, "total_amount": 12.0, "is_shared": False}
    return {**base, **overrides}


def evaluate(spark, rows, conditions):
    """Each row -> {rule: bool} for the given rule columns."""
    df = spark.createDataFrame([tuple(r[f.name] for f in SCHEMA) for r in rows], SCHEMA)
    return [r.asDict() for r in df.select(*[c.alias(n) for n, c in conditions.items()]).collect()]


def hits(result):
    return {name for name, hit in result.items() if hit}


def test_reject_rules_per_case(spark):
    cases = {
        "clean": (row(), set()),
        "previous_month": (row(pickup_datetime=datetime(2024, 1, 31, 23, 59), dropoff_datetime=FEB),
                           {"out_of_month"}),
        "next_month_start": (row(pickup_datetime=datetime(2024, 3, 1), dropoff_datetime=datetime(2024, 3, 1, 0, 5)),
                             {"out_of_month"}),
        "last_second_of_month": (row(pickup_datetime=datetime(2024, 2, 29, 23, 59, 59),
                                     dropoff_datetime=datetime(2024, 3, 1, 0, 10)), set()),
        "null_pickup": (row(pickup_datetime=None), {"out_of_month"}),
        "zero_duration": (row(dropoff_datetime=FEB), {"dropoff_before_pickup"}),
        "dropoff_first": (row(dropoff_datetime=datetime(2024, 2, 10, 9, 0)), {"dropoff_before_pickup"}),
        "null_dropoff": (row(dropoff_datetime=None), set()),
        "flex_fare_negative_fare_positive_total": (row(fare_amount=-1.0, total_amount=3.0), set()),
        "negative_total": (row(total_amount=-0.5), {"negative_amount"}),
        "null_amounts": (row(fare_amount=None, total_amount=None), set()),
        "negative_distance": (row(trip_distance=-0.1), {"negative_distance"}),
        "null_distance": (row(trip_distance=None), set()),
    }
    results = evaluate(spark, [r for r, _ in cases.values()], reject_conditions("yellow", "2024-02"))
    for (name, (_, expected)), result in zip(cases.items(), results):
        assert hits(result) == expected, name


def test_november_clock_change_trips_are_kept(spark):
    """Clocks went back 02:00 -> 01:00 on Sunday 2023-11-05."""
    def trip(day, pickup, dropoff):
        return row(pickup_datetime=datetime(2023, 11, day, *pickup), dropoff_datetime=datetime(2023, 11, day, *dropoff))

    rejected = {"dropoff_before_pickup"}
    cases = {
        "repeated_hour": (trip(5, (1, 50), (1, 10)), set()),
        "repeated_hour_edges": (trip(5, (1, 59, 59), (1, 0)), set()),
        "same_times_previous_night": (trip(4, (1, 50), (1, 10)), rejected),
        "same_times_next_sunday": (trip(12, (1, 50), (1, 10)), rejected),
        "dropoff_before_repeated_hour": (trip(5, (1, 30), (0, 59, 59)), rejected),
        "pickup_after_repeated_hour": (trip(5, (2, 0), (1, 30)), rejected),
        "placeholder_dropoff": (row(pickup_datetime=datetime(2023, 11, 5, 1, 50),
                                    dropoff_datetime=datetime(1989, 1, 1)), rejected),
        "null_dropoff": (row(pickup_datetime=datetime(2023, 11, 5, 1, 50), dropoff_datetime=None), set()),
    }
    results = evaluate(spark, [r for r, _ in cases.values()], reject_conditions("yellow", "2023-11"))
    for (name, (_, expected)), result in zip(cases.items(), results):
        assert hits(result) == expected, name
    # Same clock times on the first Sunday of another month: rejected.
    march = row(pickup_datetime=datetime(2024, 3, 3, 1, 50), dropoff_datetime=datetime(2024, 3, 3, 1, 10))
    assert hits(evaluate(spark, [march], reject_conditions("yellow", "2024-03"))[0]) == rejected


@pytest.mark.parametrize("read_rows, status", [(100, "PASS"), (99, "FAIL"), (101, "FAIL")])
def test_report_fails_unless_read_rows_equal_footer(read_rows, status):
    report = build_report("yellow", "2024-02", 100, {"read_rows": read_rows, "written_rows": read_rows}, [], 0.1, "t")
    assert (report["status"], report["footer_match"]) == (status, status == "PASS")


@pytest.mark.parametrize("absent, canonical, status", [
    ("PULocationID", "pickup_location_id", "FAIL"),
    ("tpep_pickup_datetime", "pickup_datetime", "FAIL"),
    ("cbd_congestion_fee", "cbd_congestion_fee", "PASS"),
])
def test_file_without_a_mapped_column(spark, absent, canonical, status):
    values = {c: "1" for c in COLUMN_MAP["yellow"].values()}
    values.update(tpep_pickup_datetime="2024-02-10 10:00:00", tpep_dropoff_datetime="2024-02-10 10:15:00")
    del values[absent]
    raw = spark.createDataFrame([tuple(values.values())], list(values))
    counts = count_rules(to_canonical(raw, "yellow", "test"), reject_conditions("yellow", "2024-02"),
                         flag_conditions("yellow"))
    report = build_report("yellow", "2024-02", 1, counts, missing_columns("yellow", raw.columns), 0.1, "t")
    assert (report["status"], report["missing_columns"]) == (status, [canonical])


def test_early_fhv_placeholder_dropoff_becomes_null_and_is_kept(spark):
    """fhv up to 2017-05 has 1989-01-01 00:00:00 as dropoff; a real dropoff before the pickup is still rejected."""
    dropoffs = [datetime(1989, 1, 1), datetime(1989, 1, 1), datetime(2015, 1, 5, 10, 15), datetime(2015, 1, 5, 9, 0)]
    raw = spark.createDataFrame(
        [("B00001", datetime(2015, 1, 5, 10, 0), d, 5, 6, None) for d in dropoffs],
        "dispatching_base_num string, pickup_datetime timestamp, dropOff_datetime timestamp, PUlocationID int, "
        "DOlocationID int, SR_Flag int")
    canonical = to_canonical(raw, "fhv", "test")
    assert [r.dropoff_datetime for r in canonical.collect()] == [None, None, *dropoffs[2:]]
    counts = count_rules(canonical, reject_conditions("fhv", "2015-01"), flag_conditions("fhv"))
    assert (counts["written_rows"], counts["r_dropoff_before_pickup"], counts["f_dropoff_missing"]) == (3, 1, 2)


def test_flag_rules_per_case(spark):
    cases = {
        "clean": (row(), set()),
        "null_passengers": (row(passenger_count=None), {"passenger_count_invalid"}),
        "zero_passengers": (row(passenger_count=0), {"passenger_count_invalid"}),
        "null_zone": (row(pickup_location_id=None), {"pickup_location_null"}),
        "null_dropoff": (row(dropoff_datetime=None), {"dropoff_missing"}),
        "shared": (row(is_shared=True), {"shared"}),
    }
    results = evaluate(spark, [r for r, _ in cases.values()], flag_conditions("yellow"))
    for (name, (_, expected)), result in zip(cases.items(), results):
        assert hits(result) == expected, name


def test_only_applicable_rules_are_built():
    assert set(reject_conditions("fhv", "2024-02")) == {"out_of_month", "dropoff_before_pickup"}
    assert set(flag_conditions("fhv")) == {"pickup_location_null", "dropoff_missing", "shared"}
    assert "negative_distance" in reject_conditions("hvfhv", "2024-02")


FHV_NULL_ZONE = {"taxi_type": "fhv", "pickup_location_id": None}
SILVER_ROWS = [row(), row(pickup_datetime=datetime(2024, 2, 10, 10, 59, 59), is_shared=True),
               row(pickup_datetime=datetime(2024, 2, 10, 11, 0)), row(**FHV_NULL_ZONE),
               row(**FHV_NULL_ZONE, is_shared=True)]


@pytest.fixture
def run_gold(spark, monkeypatch):
    """Run the Gold job on SILVER_ROWS with the given DQ reports; return (deleted S3 keys, error)."""
    def run(reports):
        def read_json(_bucket, key):
            for taxi_type, (status, written_rows) in reports.items():
                if key == dq_report_key("2024-02", taxi_type):
                    return {"status": status, "written_rows": written_rows}
            raise silver_to_gold.s3.exceptions.NoSuchKey({"Error": {"Code": "NoSuchKey"}}, "GetObject")

        deleted = []
        silver = spark.createDataFrame([tuple(r[f.name] for f in SCHEMA) for r in SILVER_ROWS], SCHEMA)
        monkeypatch.setattr("sys.argv", ["job", "--BUCKET=b", "--YEAR_MONTH=2024-02"])
        monkeypatch.setattr(silver_to_gold, "build_spark", lambda *_: spark)
        monkeypatch.setattr(silver_to_gold, "read_silver_month", lambda *_: silver)
        monkeypatch.setattr(silver_to_gold, "read_json", read_json)
        monkeypatch.setattr(silver_to_gold.s3, "delete_object", lambda Bucket, Key: deleted.append(Key))
        try:
            silver_to_gold.main()
        except RuntimeError as e:
            return deleted, str(e)
        return deleted, None
    return run


def test_gold_is_hourly_and_the_view_sums_it_per_month(spark, run_gold):
    reports = {"yellow": ("PASS", 3), "fhv": ("PASS", 2)}
    for _ in range(2):  # a rerun replaces the month
        assert run_gold(reports) == ([gold_pending_key("2024-02")], None)

    hourly = spark.table("glue.nyc_taxi.fact_trips_hourly")
    assert hourly.columns == ["year_month", "pickup_hour", "taxi_type", "pickup_location_id", "trips", "shared_trips"]
    ten, eleven = datetime(2024, 2, 10, 10), datetime(2024, 2, 10, 11)
    assert {tuple(r) for r in hourly.collect()} == {
        ("2024-02", ten, "yellow", 5, 2, 1), ("2024-02", eleven, "yellow", 5, 1, 0),
        ("2024-02", ten, "fhv", None, 2, 1)}

    ddl = (Path(__file__).resolve().parent.parent / "src/lib/ddl.sql").read_text()
    view = ddl.split("VIEW nyc_taxi.fact_zone_month AS\n")[1].strip().rstrip(";")
    monthly = spark.sql(view.replace("nyc_taxi.", "glue.nyc_taxi."))
    assert monthly.dtypes == [("year_month", "string"), ("taxi_type", "string"), ("pickup_location_id", "int"),
                              ("trips", "bigint"), ("shared_trips", "bigint")]
    assert {tuple(r) for r in monthly.collect()} == {("2024-02", "yellow", 5, 3, 1), ("2024-02", "fhv", None, 2, 1)}


@pytest.mark.parametrize("reports", [
    {"yellow": ("PASS", 3), "fhv": ("FAIL", 99)},  # failed reload: Silver still has the earlier fhv rows
    {"yellow": ("PASS", 3)},                       # fhv written, but the job died before its report
], ids=["fail_report", "no_report"])
def test_type_without_a_pass_report_does_not_block_the_month(run_gold, reports, capsys):
    assert run_gold(reports) == ([gold_pending_key("2024-02")], None)
    assert "2024-02 fhv: 2 trips not checked" in capsys.readouterr().out


@pytest.mark.parametrize("reports, wrong", [
    ({"yellow": ("PASS", 4), "fhv": ("FAIL", 2)}, "yellow"),
    ({"yellow": ("PASS", 3), "green": ("PASS", 1)}, "green"),  # passed, but no rows in Gold at all
], ids=["count_differs", "type_absent"])
def test_gold_mismatch_fails_and_keeps_the_month_pending(run_gold, reports, wrong):
    deleted, error = run_gold(reports)
    assert deleted == []
    assert wrong in error and "fhv" not in error


def test_column_added_later_is_added_to_the_existing_table(spark):
    def write(select, rows):
        lake.write_table(spark, spark.createDataFrame(rows, select), "evolve", "year_month")

    write("year_month string, trips int", [("2024-01", 1), ("2024-02", 2)])
    write("year_month string, fee double, trips int", [("2024-02", 0.5, 3)])
    rows = spark.table("glue.nyc_taxi.evolve").select("year_month", "trips", "fee").orderBy("year_month").collect()
    assert [tuple(r) for r in rows] == [("2024-01", 1, None), ("2024-02", 3, 0.5)]
    # A column that is gone from the code must be dropped from the table by hand: the write fails until then.
    with pytest.raises(AnalysisException, match="fee"):
        write("year_month string, trips int", [("2024-02", 4)])


def run_silver(monkeypatch, statuses, failing_write=None):
    """Run the Silver job with the given DQ status per type; return (S3 writes and table writes in order, error)."""
    log = []

    def write_table(_spark, taxi_type, _name, _partitions):
        if taxi_type == failing_write:
            raise OSError("write failed")
        log.append(("silver", taxi_type))

    monkeypatch.setattr("sys.argv", ["job", "--BUCKET=b", "--YEAR_MONTH=2024-02", f"--TAXI_TYPES={','.join(statuses)}"])
    monkeypatch.setattr(bronze_to_silver, "build_spark", lambda *_: None)
    monkeypatch.setattr(bronze_to_silver, "read_json", lambda *_: {"num_rows": 1})
    monkeypatch.setattr(bronze_to_silver, "process_type",
                        lambda _spark, _bucket, taxi_type, *_: (taxi_type, {"status": statuses[taxi_type]}))
    monkeypatch.setattr(bronze_to_silver, "write_table", write_table)
    monkeypatch.setattr(bronze_to_silver, "write_json",
                        lambda _bucket, key, body: log.append((key, body.get("status"))))
    try:
        bronze_to_silver.main()
    except Exception as e:
        return log, e
    return log, None


PENDING = (gold_pending_key("2024-02"), None)


def report(taxi_type, status):
    return dq_report_key("2024-02", taxi_type), status


def test_type_failing_dq_does_not_stop_the_others(monkeypatch):
    log, error = run_silver(monkeypatch, {"yellow": "PASS", "fhv": "FAIL", "hvfhv": "PASS"})
    assert log == [PENDING, ("silver", "yellow"), report("yellow", "PASS"), report("fhv", "FAIL"),
                   PENDING, ("silver", "hvfhv"), report("hvfhv", "PASS")]
    assert "['fhv']" in str(error)


def test_no_pass_report_when_the_silver_write_fails(monkeypatch):
    log, error = run_silver(monkeypatch, {"yellow": "PASS", "green": "PASS"}, failing_write="green")
    assert log == [PENDING, ("silver", "yellow"), report("yellow", "PASS"), PENDING]
    assert str(error) == "write failed"
