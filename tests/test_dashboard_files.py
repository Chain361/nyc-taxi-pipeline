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
    def run(*end_states):
        athena, written = FakeAthena(*end_states), []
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
    assert [w["CopySource"] for w in written[:2]] == [
        {"Bucket": "results", "Key": "dashboard/q1.csv"}, {"Bucket": "results", "Key": "dashboard/q2.csv"}]
    assert json.loads(written[2]["Body"])["updated_at"].endswith("+00:00")


def test_a_failed_query_leaves_every_published_file_as_it_was(publish):
    _, written, error = publish("SUCCEEDED", "FAILED")
    assert written == []
    assert "no such table" in error
