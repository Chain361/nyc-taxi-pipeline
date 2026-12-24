"""Loads small TLC-like files into real Delta tables, including runs that die halfway.

On Databricks TEST_SCHEMA and TEST_FILES are set by run_on_databricks.py: serverless Spark cannot read local files.
"""
import hashlib
import os
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

import lake  # noqa: E402
import load_month  # noqa: E402
import publish  # noqa: E402
from taxi_types import COLUMN_MAP  # noqa: E402

TEST_SCHEMA = os.environ.get("TEST_SCHEMA", "spark_catalog.nyc_taxi_unit")
FEB = datetime(2024, 2, 10, 10, 0)


class Month:
    """Loads small TLC-like files for 2024-02 into real tables."""
    def __init__(self, spark, files, monkeypatch):
        self.spark, self.files, self.trips = spark, files, {}
        monkeypatch.setattr(load_month, "fetch", self.write_file)

    def write_file(self, _url, folder):
        taxi_type = folder.split("taxi_type=")[1].split("/")[0]
        source = COLUMN_MAP[taxi_type]
        n = len(self.trips[taxi_type])
        table = {c: pa.array([1.0] * n) for c in [*source.values(), *(["SR_Flag"] if taxi_type == "fhv" else [])]}
        table[source["pickup_datetime"]] = pa.array(self.trips[taxi_type], pa.timestamp("us"))
        table[source["dropoff_datetime"]] = pa.array([datetime(2024, 3, 2)] * n, pa.timestamp("us"))
        os.makedirs(folder, exist_ok=True)
        path = f"{folder}/test.parquet"
        pq.write_table(pa.table(table), path)
        return path

    def load(self, **trips):
        self.trips = trips
        load_month.load(self.spark, TEST_SCHEMA, self.files, "2024-02", list(trips), 0.5, "run", "commit")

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


def test_report_holds_what_is_needed_to_repeat_the_load(month):
    month.load(yellow=[FEB])
    [(limit, path, digest, code)] = month.rows("SELECT max_reject_rate, source_file, source_sha256, code_version "
                                               "FROM dq_reports")
    assert (limit, code) == (0.5, "commit")
    with open(path, "rb") as f:
        assert hashlib.sha256(f.read()).hexdigest() == digest


def test_publish_writes_the_files_the_dashboard_reads(month):
    month.load(yellow=[FEB, FEB], fhv=[FEB])
    folder = f"{month.files}/dashboard"
    month.spark.sql(f"UPDATE {TEST_SCHEMA}.fact_trips_hourly SET pickup_location_id = NULL WHERE taxi_type = 'fhv'")
    month.spark.sql(f"INSERT INTO {TEST_SCHEMA}.dim_zone VALUES (1, 'EWR', 'Newark Airport', 'EWR')")
    publish.publish(month.spark, TEST_SCHEMA, folder)
    with open(f"{folder}/borough_hour.csv") as boroughs:
        assert boroughs.read().splitlines() == ["year_month,borough,hour_of_day,taxi_type,trips",
                                                "2024-02,Newark Airport,10,yellow,2", "2024-02,Unknown,10,fhv,1"]
    with open(f"{folder}/zone_month.csv") as zones, open(f"{folder}/hour_of_day.csv") as hours:
        assert zones.read().splitlines() == ["year_month,pickup_location_id,taxi_type,trips,shared_trips",
                                             "2024-02,,fhv,1,1", "2024-02,1,yellow,2,0"]
        assert hours.read().splitlines()[1:] == ["2024-02,10,fhv,1,1", "2024-02,10,yellow,2,0"]
