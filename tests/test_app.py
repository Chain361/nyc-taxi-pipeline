"""The dashboard against a local web server in place of the public bucket (needs requirements.txt, not Spark)."""
import json
import runpy
import threading
from functools import partial
from http.server import HTTPServer, SimpleHTTPRequestHandler
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = Path(__file__).resolve().parent.parent / "app/streamlit_app.py"


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *_args):
        pass


@pytest.fixture
def site(tmp_path, monkeypatch):
    """Folder served as the public bucket; empty at first."""
    server = HTTPServer(("127.0.0.1", 0), partial(QuietHandler, directory=str(tmp_path)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("DASHBOARD_DATA_URL", f"http://127.0.0.1:{server.server_port}")
    yield tmp_path
    server.shutdown()
    server.server_close()


def publish(folder, months):
    """Athena quotes every value and writes null as an empty field."""
    (folder / "zone_month.csv").write_text(
        '"year_month","pickup_location_id","taxi_type","trips","shared_trips"\n'
        + "".join(f'"{m}","{zone}","{t}","{trips}","1"\n' for m in months
                  for zone, t, trips in (("4", "yellow", 10), ("4", "hvfhv", 30), ("", "fhv", 5))))
    (folder / "hour_of_day.csv").write_text(
        '"year_month","hour_of_day","taxi_type","trips","shared_trips"\n'
        + "".join(f'"{m}","{h}","yellow","5","0"\n' for m in months for h in (17, 18)))
    (folder / "updated.json").write_text(json.dumps({"updated_at": "2026-12-19T09:30:00+00:00"}))


def run_app():
    st.cache_data.clear()  # as after REFRESH_SECONDS
    app = AppTest.from_file(str(APP), default_timeout=60).run()
    assert not app.exception
    return app


def test_new_month_is_shown_without_a_code_change(site):
    publish(site, ["2024-01", "2024-02"])
    app = run_app()
    assert "Latest month: " in app.caption[0].value and "yellow 2024-02" in app.caption[0].value
    assert "19 Dec 2026 09:30 UTC" in app.caption[0].value
    assert app.select_slider[0].value == "2024-02"

    publish(site, ["2024-01", "2024-02", "2026-10"])
    app = run_app()
    assert "yellow 2026-10" in app.caption[0].value
    assert app.select_slider[0].value == "2026-10"
    assert "Trips by hour of day, 2026-10" in [h.value for h in app.header]
    assert not app.warning

    app.sidebar.radio[0].set_value("Taxi only (yellow + green)").run()
    app.sidebar.checkbox[0].check().run()
    assert not app.exception


@pytest.mark.parametrize("broken", ["nothing_published", "bad_update_time"])
def test_shows_an_error_and_no_charts_when_the_data_cannot_be_read(site, broken):
    if broken == "bad_update_time":
        publish(site, ["2026-10"])
        (site / "updated.json").write_text("<html>")
    app = run_app()
    assert "cannot be reached" in app.error[0].value
    assert not app.select_slider

    publish(site, ["2026-10"])  # the next refresh recovers
    app = run_app()
    assert not app.error and "yellow 2026-10" in app.caption[0].value


def test_trend_has_a_gap_where_months_are_not_loaded_and_h1_map_ignores_other_months(site):
    publish(site, ["2024-01"])
    module = runpy.run_path(str(APP), run_name="app")
    df = pd.DataFrame({"year_month": ["2023-11", "2024-01", "2024-01"], "taxi_type": ["yellow", "yellow", "fhv"],
                       "trips": [1, 2, 3]})
    trend = module["monthly_trend"](df)
    assert [d.strftime("%Y-%m") for d in trend.index] == ["2023-11", "2023-12", "2024-01"]
    assert trend["yellow"].isna().tolist() == [False, True, False]
    assert set(module["h1_2024"](df)["year_month"]) == {"2024-01"}
