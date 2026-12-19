"""Planner and zone file refresh (no AWS, no Spark, no internet)."""
import threading
from datetime import date
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import plan
import reference_files
from job_utils import s3
from taxi_types import TAXI_TYPES, dq_report_key, gold_pending_key, tlc_url

OCT = "2026-10"
ONE_MONTH = {"start_month": OCT, "end_month": OCT}


@pytest.fixture
def lake(monkeypatch):
    """In-memory S3 objects and TLC files: add to them to set the scene."""
    class Lake:
        def __init__(self):
            self.objects, self.files = {}, {plan.KNOWN_FILE}

        def publish(self, year_month, *taxi_types):
            self.files |= {tlc_url(t, year_month) for t in taxi_types}

        def report(self, year_month, taxi_type, **fields):
            self.objects[dq_report_key(year_month, taxi_type)] = fields

    fake = Lake()

    def read_json(_bucket, key):
        if key not in fake.objects:
            raise s3.exceptions.NoSuchKey({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return fake.objects[key]

    monkeypatch.setattr(plan, "read_json", read_json)
    monkeypatch.setattr(plan, "s3_size", lambda _bucket, key: 1 if key in fake.objects else None)
    monkeypatch.setattr(plan, "source_exists", lambda url: url in fake.files)
    return fake


def test_new_month_gets_the_published_types_and_the_late_one_next_time(lake):
    lake.publish(OCT, "yellow", "green", "hvfhv")
    assert plan.plan("b", ONE_MONTH) == [{"year_month": OCT, "taxi_types": ["yellow", "green", "hvfhv"]}]
    for taxi_type in ("yellow", "green", "hvfhv"):
        lake.report(OCT, taxi_type, status="PASS")
    assert plan.plan("b", ONE_MONTH) == []
    lake.publish(OCT, "fhv")
    assert plan.plan("b", ONE_MONTH) == [{"year_month": OCT, "taxi_types": ["fhv"]}]


def test_reports_from_before_new_fields_existed_count_as_loaded(lake):
    lake.publish("2024-01", *TAXI_TYPES)
    for taxi_type in TAXI_TYPES:  # fields of a report written before PR #44
        lake.report("2024-01", taxi_type, source_rows_footer=5, read_rows=5, written_rows=5, status="PASS", run_id="x")
    assert plan.plan("b", {"start_month": "2024-01", "end_month": "2024-01"}) == []


def test_failed_type_is_planned_again(lake):
    lake.publish(OCT, "yellow", "green")
    lake.report(OCT, "yellow", status="PASS")
    lake.report(OCT, "green", status="FAIL")
    assert plan.plan("b", ONE_MONTH) == [{"year_month": OCT, "taxi_types": ["green"]}]


def test_month_whose_gold_did_not_finish_is_planned_again(lake):
    lake.publish(OCT, "yellow")
    lake.report(OCT, "yellow", status="PASS")
    lake.objects[gold_pending_key(OCT)] = {}
    assert plan.plan("b", ONE_MONTH) == [{"year_month": OCT, "taxi_types": ["yellow"]}]


def test_listed_months_are_reloaded_with_the_types_that_exist(lake):
    lake.publish("2018-05", "yellow", "green", "fhv")
    lake.report("2018-05", "yellow", status="PASS")
    work = [{"year_month": "2018-05", "taxi_types": ["yellow", "green", "fhv"]}]
    assert plan.plan("b", {"months": ["2018-05", "2018-5"]}) == work  # same month twice: loaded once
    assert plan.plan("b", {"months": ["2018-05"], "taxi_types": ["fhv"]})[0]["taxi_types"] == ["fhv"]


def test_default_range_is_the_last_12_months(lake):
    lake.publish(plan.default_start(date.today()), "yellow")
    assert len(plan.plan("b", {})) == 1
    assert plan.default_start(date(2026, 12, 18)) == "2025-12"
    assert plan.month_range("2025-11", "2026-02") == ["2025-11", "2025-12", "2026-01", "2026-02"]


def test_blocked_by_tlc_is_an_error_not_an_empty_plan(lake):
    lake.files.clear()
    with pytest.raises(OSError, match="refusing"):
        plan.plan("b", ONE_MONTH)


@pytest.mark.parametrize("event", [
    {"months": ["latest"]}, {"months": [OCT]}, {"months": [OCT], "start_month": OCT}, {"start": OCT},
    {"start_month": OCT, "end_month": "2026-09"}, {"taxi_types": ["uber"]}, {"taxi_types": []},
], ids=str)
def test_bad_input_is_an_error(lake, event):  # {"months": [OCT]}: nothing is published for it
    with pytest.raises(ValueError):
        plan.plan("b", event)


@pytest.fixture
def web():
    """Local web server: /<status> answers with it, /moved redirects, anything in `pages` is served."""
    pages: dict = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            name = self.path[1:]
            status = 302 if name == "moved" else 200 if name in pages else int(name)
            body = pages.get(name, b"")
            self.send_response(status)
            if name == "moved":
                self.send_header("Location", "/200")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_HEAD(self):
            self.do_GET()

        def log_message(self, *_args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", pages
    server.shutdown()


def test_source_exists_follows_redirects_and_does_not_hide_errors(web):
    base, _ = web
    assert plan.source_exists(f"{base}/200") and plan.source_exists(f"{base}/moved")
    assert not plan.source_exists(f"{base}/403") and not plan.source_exists(f"{base}/404")
    with pytest.raises(OSError):
        plan.source_exists(f"{base}/400")


def test_bad_geojson_url_keeps_the_old_map_and_still_refreshes_the_lookup(web, monkeypatch):
    base, pages = web
    pages["zones.csv"] = b'"LocationID","Borough","Zone","service_zone"\r\n1,"EWR","Newark Airport","EWR"\r\n'
    pages["error.html"] = b"<html>maintenance</html>"
    stored = {}
    monkeypatch.setattr(s3, "put_object", lambda Bucket, Key, Body: stored.update({Key: Body}))
    monkeypatch.setenv("BUCKET", "b")
    monkeypatch.setenv("ZONE_LOOKUP_URL", f"{base}/zones.csv")
    for bad in ("404", "error.html"):
        monkeypatch.setenv("ZONES_GEOJSON_URL", f"{base}/{bad}")
        with pytest.raises(RuntimeError, match="taxi_zones.geojson"):
            reference_files.handler({}, None)
    assert stored == {"bronze/lookup/taxi_zone_lookup.csv": pages["zones.csv"]}

    monkeypatch.setenv("ZONE_LOOKUP_URL", f"{base}/error.html")  # must not replace the CSV that dim_zone reads
    stored.clear()
    with pytest.raises(RuntimeError, match="taxi_zone_lookup.csv"):
        reference_files.handler({}, None)
    assert stored == {}
