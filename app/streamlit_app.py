"""Dashboard over the summary files that the pipeline publishes after every run (src/lib/dashboard_files.py).

Run `streamlit run app/streamlit_app.py`. No AWS credentials: the files are public, and samples/ is the fallback.
"""
from __future__ import annotations

import json
import os
import urllib.request
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# Stack output DashboardDataUrl. Set the variable to read another stack's files.
DATA_URL = os.environ.get("DASHBOARD_DATA_URL", "https://nyc-taxi-lake-748659315043-dashboard.s3.us-east-1.amazonaws.com")
REFRESH_SECONDS = 180  # cache age + rerun of an open page: new files show within about twice this
SAMPLES = Path(__file__).resolve().parent.parent / "samples"
TAXI_ONLY = ["yellow", "green"]
TYPE_COLORS = {"yellow": "#f2c200", "green": "#2e9e44", "fhv": "#7f7f7f", "hvfhv": "#3b6fd6"}
ZONE_ID_PROPERTY = "locationid"  # string property in NYC Open Data dataset 8meu-9t5y
MAP_CENTER = {"lat": 40.70, "lon": -73.94}


def fetch(name: str):
    return urllib.request.urlopen(f"{DATA_URL}/{name}", timeout=10)


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner="Loading the latest data")
def load_data() -> tuple[pd.DataFrame, pd.DataFrame | None, str | None]:
    """Trips per month and zone, trips per month and hour, publish time. The last two are None for samples/."""
    try:
        with fetch("zone_month.csv") as zones, fetch("hour_of_day.csv") as hours, fetch("updated.json") as updated:
            return pd.read_csv(zones), pd.read_csv(hours), json.load(updated)["updated_at"]
    except (OSError, ValueError, KeyError) as e:  # unreachable, or not the files we expect
        print(f"[DASHBOARD] {DATA_URL} not usable, showing samples/: {e!r}")
        return pd.read_csv(SAMPLES / "fact_zone_month.csv"), None, None


@st.cache_data
def load_zones() -> dict:
    return json.loads((SAMPLES / "taxi_zones.geojson").read_text())


def apply_definition(fact: pd.DataFrame, taxi_only: bool, exclude_shared: bool) -> pd.DataFrame:
    df = fact[fact["taxi_type"].isin(TAXI_ONLY)] if taxi_only else fact
    trips = df["trips"] - df["shared_trips"] if exclude_shared else df["trips"]
    return df.assign(trips=trips)


def h1_2024(df: pd.DataFrame) -> pd.DataFrame:
    return df[df["year_month"].between("2024-01", "2024-06")]


def monthly_trend(df: pd.DataFrame) -> pd.DataFrame:
    """Month x type, with an empty row for every month that is not loaded so that no line is drawn across it."""
    trend = df.pivot_table(index="year_month", columns="taxi_type", values="trips", aggfunc="sum")
    trend.index = pd.to_datetime(trend.index, format="%Y-%m")
    return trend.reindex(pd.date_range(trend.index.min(), trend.index.max(), freq="MS", name="month"))


def choropleth(df: pd.DataFrame, zones: dict, color: str, **kwargs):
    return px.choropleth_map(df, geojson=zones, locations="zone_id", featureidkey=f"properties.{ZONE_ID_PROPERTY}",
                             color=color, center=MAP_CENTER, zoom=9, opacity=0.7, map_style="carto-positron",
                             **kwargs)


def by_zone(df: pd.DataFrame) -> pd.DataFrame:
    zoned = df.dropna(subset=["pickup_location_id"])
    return zoned.assign(zone_id=zoned["pickup_location_id"].astype(int).astype(str))


def show_freshness(fact: pd.DataFrame, updated_at: str | None) -> None:
    if updated_at is None:
        st.warning("The latest data cannot be reached. Showing the saved H1 2024 copy.")
        return
    latest = fact.groupby("taxi_type")["year_month"].max().sort_values(ascending=False)
    st.caption(f"Updated {pd.Timestamp(updated_at):%d %b %Y %H:%M} UTC, after the last pipeline run. Latest month: "
               + ", ".join(f"{taxi_type} {month}" for taxi_type, month in latest.items())
               + ". TLC publishes a month 4 to 6 weeks after it ends.")


@st.fragment(run_every=REFRESH_SECONDS)  # an open page also picks up new files
def show_charts(taxi_only: bool, exclude_shared: bool) -> None:
    fact, hours, updated_at = load_data()
    zones = load_zones()
    show_freshness(fact, updated_at)
    df = apply_definition(fact, taxi_only, exclude_shared)

    st.header("Original question: H1 2024")
    h1 = h1_2024(fact).groupby("taxi_type", as_index=False)["trips"].sum()
    left, right = st.columns(2)
    left.plotly_chart(px.bar(h1[h1["taxi_type"].isin(TAXI_ONLY)], x="taxi_type", y="trips", color="taxi_type",
                             color_discrete_map=TYPE_COLORS, title="Taxi only"), width="stretch")
    right.plotly_chart(px.bar(h1, x="taxi_type", y="trips", color="taxi_type", color_discrete_map=TYPE_COLORS,
                              title="All types"), width="stretch")

    st.header("Trend by type (H1, H2)")
    st.plotly_chart(px.line(monthly_trend(df), markers=True, labels={"value": "trips"},
                            color_discrete_map=TYPE_COLORS), width="stretch")
    st.caption("Only loaded months have a point. Uber and Lyft trips are in fhv until January 2019 and in hvfhv from "
               "February 2019, so fhv drops and hvfhv starts there.")

    months = sorted(df["year_month"].unique())
    month = st.select_slider("Month", options=months, value=months[-1]) if len(months) > 1 else months[0]

    st.header(f"Trips by hour of day, {month}")
    if hours is None:
        st.info("Not available in the saved copy.")
    else:
        hourly = apply_definition(hours[hours["year_month"] == month], taxi_only, exclude_shared)
        st.plotly_chart(px.line(hourly, x="hour_of_day", y="trips", color="taxi_type", markers=True,
                                color_discrete_map=TYPE_COLORS), width="stretch")
        st.caption("Pickup hour, New York time. Total of the month.")

    st.header(f"Trips by pickup zone, {month} (H5)")
    monthly = by_zone(df[df["year_month"] == month]).groupby("zone_id", as_index=False)["trips"].sum()
    st.plotly_chart(choropleth(monthly, zones, "trips"), width="stretch")

    st.header("Dominant type per zone, H1 2024 (H5)")
    totals = by_zone(h1_2024(df)).groupby(["zone_id", "taxi_type"], as_index=False)["trips"].sum()
    dominant = totals.loc[totals.groupby("zone_id")["trips"].idxmax()]
    st.plotly_chart(choropleth(dominant, zones, "taxi_type", color_discrete_map=TYPE_COLORS,
                               hover_data=["trips"]), width="stretch")
    st.caption("Zones only; trips with null pickup zone (mostly fhv) are not mapped.")


def main() -> None:
    st.set_page_config(page_title="NYC TLC trip types", layout="wide")
    st.title("Which TLC trip type is used most?")
    # Outside the fragment: a fragment cannot write to the sidebar.
    taxi_only = st.sidebar.radio("Types", ["All types", "Taxi only (yellow + green)"]) != "All types"
    exclude_shared = st.sidebar.checkbox("Exclude shared/pooled trips")
    show_charts(taxi_only, exclude_shared)


main()
