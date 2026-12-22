"""Planner, zone lookup and download checks (no Spark, no internet)."""
import hashlib
import threading
from datetime import date
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import plan
from taxi_types import TAXI_TYPES, tlc_url

OCT = "2026-10"
ONE_MONTH = {"start_month": OCT, "end_month": OCT}


@pytest.fixture
def tlc(monkeypatch):
    """Publish TLC files with tlc(month, *types); tlc.files is the set of URLs."""
    def publish(year_month, *taxi_types):
        publish.files |= {tlc_url(t, year_month) for t in taxi_types}

    publish.files = {plan.KNOWN_FILE}
    monkeypatch.setattr(plan, "source_exists", lambda url: url in publish.files)
    return publish


def test_new_month_gets_the_published_types_and_the_late_one_next_time(tlc):
    tlc(OCT, "yellow", "green", "hvfhv")
    assert plan.plan(ONE_MONTH, set()) == [{"year_month": OCT, "taxi_types": ["yellow", "green", "hvfhv"]}]
    loaded = {(OCT, t) for t in ("yellow", "green", "hvfhv")}
    assert plan.plan(ONE_MONTH, loaded) == []
    tlc(OCT, "fhv")
    assert plan.plan(ONE_MONTH, loaded) == [{"year_month": OCT, "taxi_types": ["fhv"]}]


def test_listed_months_are_reloaded_with_the_types_that_exist(tlc):
    tlc("2018-05", "yellow", "green", "fhv")
    loaded = {("2018-05", "yellow")}
    work = [{"year_month": "2018-05", "taxi_types": ["yellow", "green", "fhv"]}]
    assert plan.plan({"months": ["2018-05", "2018-5"]}, loaded) == work  # same month twice: loaded once
    assert plan.plan({"months": ["2018-05"], "taxi_types": ["fhv"]}, loaded)[0]["taxi_types"] == ["fhv"]


def test_default_range_is_the_last_12_months(tlc):
    tlc(plan.default_start(date.today()), *TAXI_TYPES)
    assert len(plan.plan({}, set())) == 1
    assert plan.default_start(date(2026, 12, 18)) == "2025-12"
    assert plan.month_range("2025-11", "2026-02") == ["2025-11", "2025-12", "2026-01", "2026-02"]


def test_blocked_by_tlc_is_an_error_not_an_empty_plan(tlc):
    tlc.files.clear()
    with pytest.raises(OSError, match="refusing"):
        plan.plan(ONE_MONTH, set())


@pytest.mark.parametrize("event", [
    {"months": ["latest"]}, {"months": [OCT]}, {"months": [OCT], "start_month": OCT}, {"start": OCT},
    {"start_month": OCT, "end_month": "2026-09"}, {"taxi_types": ["uber"]}, {"taxi_types": []},
], ids=str)
def test_bad_input_is_an_error(tlc, event):  # {"months": [OCT]}: nothing is published for it
    with pytest.raises(ValueError):
        plan.plan(event, set())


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
            self.send_header("Content-Length", str(len(body) + pages.get("missing_bytes", 0)))
            self.send_header("ETag", f'"{hashlib.md5(body).hexdigest()}"')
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


def test_fetch_keeps_every_version_and_downloads_each_once(web, tmp_path):
    fetch = pytest.importorskip("load_month", exc_type=ImportError).fetch  # needs pyspark
    base, pages = web
    folder = tmp_path / "month=05"
    pages["trips.parquet"] = b"abc"
    first = fetch(f"{base}/trips.parquet", str(folder))
    with open(first, "ab") as f:
        f.write(b"!")  # to see that it is not downloaded again
    assert fetch(f"{base}/trips.parquet", str(folder)) == first
    pages["trips.parquet"] = b"xyz"  # revised by TLC, same size
    second = fetch(f"{base}/trips.parquet", str(folder))
    assert {p.read_bytes() for p in folder.iterdir()} == {b"abc!", b"xyz"} and second != first


def test_truncated_download_leaves_no_file(web, tmp_path):
    fetch = pytest.importorskip("load_month", exc_type=ImportError).fetch
    base, pages = web
    pages["trips.parquet"], pages["missing_bytes"] = b"abc", 2
    with pytest.raises(OSError):
        fetch(f"{base}/trips.parquet", str(tmp_path / "month=05"))
    assert not list((tmp_path / "month=05").glob("*.parquet"))
