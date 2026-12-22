"""DQ rules, the load of a month and the Gold aggregate on Spark with Delta.

CI runs these on local Spark (requirements-spark.txt + Java 17). On Databricks set TEST_SCHEMA (catalog.schema for the
test tables, dropped afterwards) and TEST_FILES (a volume path): serverless Spark cannot read local files.
"""
import os
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

import lake  # noqa: E402
import load_month  # noqa: E402
from bronze_to_silver import build_report, count_rules, flag_conditions, reject_conditions, to_canonical  # noqa: E402
from silver_to_gold import check_against_reports, fact_trips_hourly  # noqa: E402
from taxi_types import COLUMN_MAP, missing_columns  # noqa: E402

pytestmark = pytest.mark.spark

TEST_SCHEMA = os.environ.get("TEST_SCHEMA", "spark_catalog.nyc_taxi_unit")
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
    if "TEST_SCHEMA" not in os.environ:
        from delta import configure_spark_with_delta_pip

        configure_spark_with_delta_pip(
            SparkSession.builder.master("local[2]").appName("tests")
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")).getOrCreate()
    return lake.get_spark()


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
    for (name, (_, expected)), result in zip(cases.items(), results, strict=True):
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
    for (name, (_, expected)), result in zip(cases.items(), results, strict=True):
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
    for (name, (_, expected)), result in zip(cases.items(), results, strict=True):
        assert hits(result) == expected, name


def test_only_applicable_rules_are_built():
    assert set(reject_conditions("fhv", "2024-02")) == {"out_of_month", "dropoff_before_pickup"}
    assert set(flag_conditions("fhv")) == {"pickup_location_null", "dropoff_missing", "shared"}
    assert "negative_distance" in reject_conditions("hvfhv", "2024-02")


def test_gold_counts_per_hour_type_and_zone(spark):
    no_zone = {"taxi_type": "fhv", "pickup_location_id": None}
    rows = [row(), row(pickup_datetime=datetime(2024, 2, 10, 10, 59, 59), is_shared=True),
            row(pickup_datetime=datetime(2024, 2, 10, 11, 0)), row(**no_zone), row(**no_zone, is_shared=True)]
    silver = spark.createDataFrame([tuple(r[f.name] for f in SCHEMA) for r in rows], SCHEMA)
    ten, eleven = datetime(2024, 2, 10, 10), datetime(2024, 2, 10, 11)
    assert {tuple(r) for r in fact_trips_hourly(silver, "2024-02").collect()} == {
        ("2024-02", ten, "yellow", 5, 2, 1), ("2024-02", eleven, "yellow", 5, 1, 0),
        ("2024-02", ten, "fhv", None, 2, 1)}


def test_gold_must_equal_the_reports():
    check_against_reports("2024-02", {"yellow": 3, "fhv": 2}, {"yellow": 3})  # fhv has no usable report: not checked
    for gold in ({"yellow": 4}, {}):
        with pytest.raises(RuntimeError, match="yellow"):
            check_against_reports("2024-02", gold, {"yellow": 3})


class Month:
    """Loads small TLC-like files for 2024-02 into real tables."""
    def __init__(self, spark, files, monkeypatch):
        self.spark, self.files, self.trips = spark, files, {}
        monkeypatch.setattr(load_month, "fetch", self.write_file)

    def write_file(self, _url, path):
        taxi_type = path.split("taxi_type=")[1].split("/")[0]
        source = COLUMN_MAP[taxi_type]
        n = len(self.trips[taxi_type])
        table = {c: pa.array([1.0] * n) for c in [*source.values(), *(["SR_Flag"] if taxi_type == "fhv" else [])]}
        table[source["pickup_datetime"]] = pa.array(self.trips[taxi_type], pa.timestamp("us"))
        table[source["dropoff_datetime"]] = pa.array([datetime(2024, 3, 2)] * n, pa.timestamp("us"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        pq.write_table(pa.table(table), path)

    def load(self, **trips):
        self.trips = trips
        load_month.load(self.spark, TEST_SCHEMA, self.files, "2024-02", list(trips), 0.5, "test")

    def rows(self, query):
        return {tuple(r) for r in self.spark.sql(query.replace("FROM ", f"FROM {TEST_SCHEMA}.")).collect()}

    def gold(self):
        return self.rows("SELECT taxi_type, trips FROM fact_zone_month WHERE year_month = '2024-02'")

    def reports(self):
        return self.rows("SELECT taxi_type, status, written_rows, in_gold FROM dq_reports")


@pytest.fixture(scope="session")
def files(spark, tmp_path_factory):
    """Folder for the TLC-like files. One schema for the session: a recreated volume is not visible to open()."""
    spark.sql(f"DROP SCHEMA IF EXISTS {TEST_SCHEMA} CASCADE")
    spark.sql(f"CREATE SCHEMA {TEST_SCHEMA}")
    volume = os.environ.get("TEST_FILES")
    if volume:
        spark.sql(f"CREATE VOLUME {TEST_SCHEMA}.{volume.rsplit('/', 1)[1]}")
    yield volume or str(tmp_path_factory.mktemp("files"))
    spark.sql(f"DROP SCHEMA {TEST_SCHEMA} CASCADE")


@pytest.fixture
def month(spark, files, monkeypatch):
    for table in lake.TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {TEST_SCHEMA}.{table}")
    lake.create_tables(spark, TEST_SCHEMA)
    return Month(spark, files, monkeypatch)


JAN = datetime(2024, 1, 31)


def test_rerun_replaces_the_type_and_leaves_the_others(month):
    month.load(yellow=[FEB, FEB, JAN], fhv=[FEB])  # the January trip is rejected
    assert month.gold() == {("yellow", 2), ("fhv", 1)}
    assert month.reports() == {("yellow", "PASS", 2, True), ("fhv", "PASS", 1, True)}
    for _ in range(2):
        month.load(yellow=[FEB, FEB, FEB])
        assert month.gold() == {("yellow", 3), ("fhv", 1)}
    assert month.rows("SELECT rejects['out_of_month'], rejects['negative_amount'] FROM dq_reports "
                      "WHERE taxi_type = 'fhv'") == {(0, None)}  # not applicable is null, not 0


def test_type_failing_dq_keeps_its_old_rows_and_does_not_stop_the_others(month):
    month.load(fhv=[FEB])
    with pytest.raises(RuntimeError, match="fhv"):
        month.load(fhv=[JAN, JAN, FEB], yellow=[FEB, FEB])
    assert month.gold() == {("yellow", 2), ("fhv", 1)}
    assert month.reports() == {("yellow", "PASS", 2, True), ("fhv", "FAIL", 1, False)}


@pytest.mark.parametrize("dies_at", ["trips_clean", "fact_trips_hourly"])
def test_run_that_dies_halfway_is_not_marked_as_loaded(month, monkeypatch, dies_at):
    month.load(yellow=[FEB])
    replace_rows = load_month.replace_rows

    def dying(df, table, where):
        if table.endswith(dies_at):
            raise OSError("killed")
        replace_rows(df, table, where)

    monkeypatch.setattr(load_month, "replace_rows", dying)
    with pytest.raises(OSError, match="killed"):
        month.load(yellow=[FEB, FEB])
    assert month.reports() == {("yellow", "PASS", 2, False)}  # the planner takes in_gold = false as missing
    monkeypatch.setattr(load_month, "replace_rows", replace_rows)
    month.load(yellow=[FEB, FEB])
    assert month.gold() == {("yellow", 2)} and month.reports() == {("yellow", "PASS", 2, True)}


def test_column_added_later_is_added_to_the_existing_table(spark, month, monkeypatch):
    month.load(yellow=[FEB])
    monkeypatch.setitem(lake.TABLES, "dim_zone", {**lake.TABLES["dim_zone"], "note": "string"})
    lake.create_tables(spark, TEST_SCHEMA)
    assert spark.table(f"{TEST_SCHEMA}.dim_zone").columns[-1] == "note"
    assert month.gold() == {("yellow", 1)}  # existing rows are kept
