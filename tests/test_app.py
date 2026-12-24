"""The dashboard against a local web server in place of the public files (needs requirements.txt, not Spark)."""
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
TRIPS = {"yellow": 20, "green": 5, "hvfhv": 70, "fhv": 5}


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *_args):
        pass


@pytest.fixture
def site(tmp_path, monkeypatch):
    """Folder served as the public files; empty at first."""
    server = HTTPServer(("127.0.0.1", 0), partial(QuietHandler, directory=str(tmp_path)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("DASHBOARD_DATA_URL", f"http://127.0.0.1:{server.server_port}")
    yield tmp_path
    server.shutdown()
    server.server_close()


@pytest.fixture(scope="module")
def app_module():
    return runpy.run_path(str(APP), run_name="app")


def publish(folder, months, late_fhv=()):
    """As src/publish.py writes them: null is an empty field. fhv is not loaded yet for the months in late_fhv."""
    rows = [(m, t, n) for m in months for t, n in TRIPS.items() if not (t == "fhv" and m in late_fhv)]
    (folder / "borough_hour.csv").write_text(
        "year_month,borough,hour_of_day,taxi_type,trips\n"
        + "".join(f"{m},{'Unknown' if t == 'fhv' else 'Queens'},{h},{t},{n}\n" for m, t, n in rows for h in (0, 17)))
    (folder / "zone_month.csv").write_text(
        "year_month,pickup_location_id,taxi_type,trips,shared_trips\n"
        + "".join(f"{m},{'' if t == 'fhv' else 7},{t},{2 * n},0\n" for m, t, n in rows))
    (folder / "updated.json").write_text(json.dumps({"updated_at": "2026-12-19T09:30:00+00:00"}))


def run_app():
    st.cache_data.clear()  # as after REFRESH_SECONDS
    app = AppTest.from_file(str(APP), default_timeout=60).run()
    assert not app.exception
    return app


def test_new_month_is_shown_without_a_code_change(site):
    publish(site, ["2024-01"])
    app = run_app()
    assert "all four types: 2024-01" in app.caption[0].value and "19 Dec 2026 09:30 UTC" in app.caption[0].value
    assert not app.select_slider

    publish(site, ["2024-01", "2024-10", "2026-10"])
    app = run_app()
    assert "all four types: 2026-10" in app.caption[0].value
    assert app.select_slider[0].value == ("2024-10", "2026-10")  # first and last October
    assert app.dataframe[0].value.loc["All boroughs", "hvfhv %"] == 70
    assert "Unknown" in app.dataframe[0].value.index

    app.radio[0].set_value("fhv").run()
    app.selectbox[0].set_value("Queens").run()
    app.select_slider[0].set_value(("2024-10", "2024-10")).run()
    assert not app.exception


def test_month_waits_until_all_four_types_are_loaded(site):
    publish(site, ["2024-01", "2024-02"], late_fhv=["2024-02"])
    assert "all four types: 2024-01" in run_app().caption[0].value
    publish(site, ["2024-02"], late_fhv=["2024-02"])
    assert "No month has all four" in run_app().info[0].value


@pytest.mark.parametrize("broken", ["nothing_published", "bad_update_time"])
def test_shows_an_error_and_no_charts_when_the_data_cannot_be_read(site, broken):
    if broken == "bad_update_time":
        publish(site, ["2026-10"])
        (site / "updated.json").write_text("<html>")
    app = run_app()
    assert "cannot be reached" in app.error[0].value
    assert not app.dataframe

    publish(site, ["2026-10"])  # the next refresh recovers
    app = run_app()
    assert not app.error and "2026-10" in app.caption[0].value


def test_shares_add_up_to_100_and_a_type_without_trips_is_zero(app_module):
    df = pd.DataFrame({"borough": ["Bronx", "Bronx", "Queens"], "taxi_type": ["yellow", "hvfhv", "hvfhv"],
                       "trips": [1, 3, 9]})
    result = app_module["shares"](df, ["borough"]).set_index(["borough", "taxi_type"])["share"]
    assert result["Bronx"].to_dict() == {"yellow": 25, "green": 0, "hvfhv": 75, "fhv": 0}
    assert result["Queens", "yellow"] == 0 and result.groupby("borough").sum().tolist() == [100, 100]


def test_trend_has_a_gap_where_months_are_not_loaded(app_module):
    df = pd.DataFrame({"year_month": ["2023-11", "2024-01"], "taxi_type": ["yellow", "yellow"], "trips": [1, 2]})
    yellow = app_module["trend"](df).query("taxi_type == 'yellow'")
    assert yellow["month"].dt.strftime("%Y-%m").tolist() == ["2023-11", "2023-12", "2024-01"]
    assert yellow["share"].isna().tolist() == [False, True, False]


def test_months_before_uber_and_lyft_had_their_own_type_are_left_out(app_module):
    df = pd.DataFrame([(m, t, 1) for m in ("2019-01", "2019-02") for t in TRIPS],
                      columns=["year_month", "taxi_type", "trips"])
    assert set(app_module["comparable"](df)["year_month"]) == {"2019-02"}
