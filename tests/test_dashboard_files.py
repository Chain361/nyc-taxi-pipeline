"""Publishing the dashboard's summary files (no AWS)."""
import json

import pytest

import dashboard_files


class FakeAthena:
    """Each query is RUNNING once, then ends in the next of the given states."""
    def __init__(self, *end_states):
        self.end_states, self.queries, self.polls = end_states, [], 0

    def start_query_execution(self, QueryString, ResultConfiguration):
        self.queries.append((QueryString, ResultConfiguration["OutputLocation"]))
        return {"QueryExecutionId": f"q{len(self.queries)}"}

    def get_query_execution(self, QueryExecutionId):
        self.polls += 1
        state = "RUNNING" if self.polls % 2 else self.end_states[int(QueryExecutionId[1:]) - 1]
        return {"QueryExecution": {"Status": {"State": state, "StateChangeReason": "no such table"}}}


@pytest.fixture
def publish(monkeypatch):
    def run(*end_states, ddl=None):
        """end_states of the dashboard queries, after the DDL statements (all SUCCEEDED unless ddl is given)."""
        ddl = ddl or ("SUCCEEDED",) * len(dashboard_files.ddl_statements("data"))
        athena, written = FakeAthena(*ddl, *end_states), []
        monkeypatch.setenv("BUCKET", "data")
        monkeypatch.setenv("ATHENA_BUCKET", "results")
        monkeypatch.setenv("DASHBOARD_BUCKET", "public")
        monkeypatch.setattr(dashboard_files.boto3, "client", lambda _name: athena)
        monkeypatch.setattr(dashboard_files.time, "sleep", lambda _seconds: None)
        monkeypatch.setattr(dashboard_files.s3, "copy_object", lambda **kw: written.append(kw))
        monkeypatch.setattr(dashboard_files.s3, "put_object", lambda **kw: written.append(kw))
        try:
            dashboard_files.handler({}, None)
        except RuntimeError as e:
            return athena, written, str(e)
        return athena, written, None
    return run


def test_publishes_the_query_results_then_the_update_time(publish):
    athena, written, error = publish("SUCCEEDED", "SUCCEEDED")
    assert error is None
    assert {location for _, location in athena.queries} == {"s3://results/dashboard/"}
    assert [(w["Bucket"], w["Key"]) for w in written] == [
        ("public", "zone_month.csv"), ("public", "hour_of_day.csv"), ("public", "updated.json")]
    last = len(athena.queries)  # the dashboard queries come after the DDL
    assert [w["CopySource"]["Key"] for w in written[:2]] == [f"dashboard/q{last - 1}.csv", f"dashboard/q{last}.csv"]
    assert athena.queries[0][0].startswith("DROP TABLE")
    assert json.loads(written[2]["Body"])["updated_at"].endswith("+00:00")


def test_a_failed_query_leaves_every_published_file_as_it_was(publish):
    _, written, error = publish("SUCCEEDED", "FAILED")
    assert written == []
    assert "no such table" in error


def test_ddl_drops_the_external_tables_then_runs_every_statement_with_the_bucket():
    statements = dashboard_files.ddl_statements("data")
    assert statements[:2] == ["DROP TABLE IF EXISTS nyc_taxi.dq_reports", "DROP TABLE IF EXISTS nyc_taxi.dim_zone"]
    assert [s.split("(")[0].split(" AS")[0].strip() for s in statements[2:]] == [
        "CREATE EXTERNAL TABLE IF NOT EXISTS nyc_taxi.dq_reports",
        "CREATE EXTERNAL TABLE IF NOT EXISTS nyc_taxi.dim_zone",
        "CREATE OR REPLACE VIEW nyc_taxi.fact_zone_month"]
    assert all("--" not in s and "<BUCKET>" not in s and not s.endswith(";") for s in statements)
    assert "LOCATION 's3://data/dq_reports/'" in statements[2]
    assert "'s3://data/dq_reports/year_month=${year_month}/taxi_type=${taxi_type}/'" in statements[2]


def test_a_failed_ddl_statement_publishes_nothing(publish):
    # Before Gold has a first month, the view fails: the run's alert says so and the next run retries.
    athena, written, error = publish(ddl=("SUCCEEDED", "SUCCEEDED", "SUCCEEDED", "SUCCEEDED", "FAILED"))
    assert written == [] and "no such table" in error
    assert len(athena.queries) == 5  # no dashboard query after the failure
