"""Dashboard over the summary files that the pipeline writes after every run (src/publish.py).

Run `streamlit run app/streamlit_app.py`. No credentials: .github/workflows/dashboard.yml makes the files public.
samples/ holds only the zone shapes, which do not change.
"""
from __future__ import annotations

import json
import os
import urllib.request
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# Set the variable to read other files.
DATA_URL = os.environ.get("DASHBOARD_DATA_URL",
                          "https://raw.githubusercontent.com/Chain361/nyc-taxi-pipeline/dashboard-data")
REFRESH_SECONDS = 180  # cache age + rerun of an open page: new files show within about twice this
ZONES_FILE = Path(__file__).resolve().parent.parent / "samples/taxi_zones.geojson"
TYPES = {"yellow": "Yellow taxi", "green": "Green taxi", "hvfhv": "Uber, Lyft (hvfhv)", "fhv": "Other for-hire (fhv)"}
TYPE_COLORS = {"yellow": "#f2c200", "green": "#2e9e44", "fhv": "#7f7f7f", "hvfhv": "#3b6fd6"}
BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]
ALL = "All boroughs"
FIRST_MONTH = "2019-02"  # before it Uber and Lyft are counted in fhv, so shares do not compare
FHV_NOTE = "About 80% of fhv trips have no pickup zone, so the share of fhv is too low in every borough."
MIN_ZONE_TRIPS = 100  # a share of fewer trips in a month is noise
ZONE_ID_PROPERTY = "locationid"  # string property in NYC Open Data dataset 8meu-9t5y
MAP_CENTER = {"lat": 40.70, "lon": -73.97}


def fetch(name: str):
    return urllib.request.urlopen(f"{DATA_URL}/{name}", timeout=10)


@st.cache_data(ttl=REFRESH_SECONDS, show_spinner="Loading the latest data")
def load_data() -> tuple[pd.DataFrame, pd.DataFrame, str]:
    """Trips per month, borough and hour; trips per month and zone; publish time. A failure is not cached."""
    with fetch("borough_hour.csv") as hours, fetch("zone_month.csv") as zones, fetch("updated.json") as updated:
        return comparable(pd.read_csv(hours)), pd.read_csv(zones), json.load(updated)["updated_at"]


@st.cache_data
def load_zones() -> dict:
    return json.loads(ZONES_FILE.read_text())


def comparable(trips: pd.DataFrame) -> pd.DataFrame:
    """Only months that hold all four types: while one is missing, the shares of the others are too high."""
    types = trips.groupby("year_month")["taxi_type"].transform("nunique")
    return trips[(types == len(TYPES)) & (trips["year_month"] >= FIRST_MONTH)]


def shares(trips: pd.DataFrame, by: list[str]) -> pd.DataFrame:
    """Long table: trips of every type per group, the group's total, and the share in percent (0 for no trips)."""
    wide = trips.pivot_table(index=by, columns="taxi_type", values="trips", aggfunc="sum", fill_value=0)
    long = wide.reindex(columns=list(TYPES), fill_value=0).stack().rename("trips").reset_index()
    long["total"] = long.groupby(by)["trips"].transform("sum")
    return long.assign(share=100 * long["trips"] / long["total"])


def trend(trips: pd.DataFrame) -> pd.DataFrame:
    """Share per month and type, with an empty row for every month without data so that no line is drawn across it."""
    df = shares(trips, ["year_month"])
    df["month"] = pd.to_datetime(df["year_month"], format="%Y-%m")
    months = pd.date_range(df["month"].min(), df["month"].max(), freq="MS", name="month")
    grid = pd.MultiIndex.from_product([months, list(TYPES)], names=["month", "taxi_type"])
    return df.set_index(["month", "taxi_type"]).reindex(grid).reset_index()


def show_trend(hours: pd.DataFrame) -> None:
    borough = st.selectbox("Pickup borough", [ALL, *BOROUGHS])
    df = trend(hours if borough == ALL else hours[hours["borough"] == borough])

    st.header("Monthly trips, all types together")
    fig = px.line(df, x="month", y="trips", color="taxi_type", markers=True, color_discrete_map=TYPE_COLORS,
                  labels={"month": "", "taxi_type": ""})
    fig.for_each_trace(lambda trace: trace.update(name=TYPES[trace.name], hovertemplate="%{y:,.0f}"))
    fig.update_layout(hovermode="x unified", xaxis_hoverformat="%b %Y")
    st.plotly_chart(fig, width="stretch")

    st.header("How has each type's share changed?")
    fig = px.line(df, x="month", y="share", color="taxi_type", facet_col="taxi_type", facet_col_wrap=2,
                  facet_row_spacing=0.16, facet_col_spacing=0.08, color_discrete_map=TYPE_COLORS, height=560,
                  labels={"share": "", "month": ""}, custom_data=["trips"])
    fig.update_traces(hovertemplate="%{x|%b %Y}<br>%{y:.2f}% of trips<br>%{customdata[0]:,.0f} trips<extra></extra>")
    fig.for_each_annotation(lambda a: a.update(text=TYPES[a.text.split("=")[-1]], font_size=15))
    fig.update_yaxes(matches=None, showticklabels=True, rangemode="tozero", ticksuffix="%")
    fig.update_xaxes(showticklabels=True)
    fig.update_layout(showlegend=False)
    st.plotly_chart(fig, width="stretch")
    st.caption(f"Share of all trips picked up in: {borough}. **Each panel has its own scale**, so that small types "
               "stay readable: compare shapes between panels, and read the axis for size. Starts in February 2019, "
               "when Uber and Lyft moved from fhv to hvfhv." + ("" if borough == ALL else f" {FHV_NOTE}"))


def show_borough_hour(hours: pd.DataFrame, taxi_type: str, before: str, after: str) -> None:
    st.header(f"{TYPES[taxi_type]}: share by borough and hour")
    months = list(dict.fromkeys([before, after]))  # one line when both ends of the slider are the same month
    df = shares(hours[hours["year_month"].isin(months) & hours["borough"].isin(BOROUGHS)],
                ["year_month", "borough", "hour_of_day"])
    df = df[df["taxi_type"] == taxi_type]
    fig = px.line(df, x="hour_of_day", y="share", line_dash="year_month", facet_col="borough", facet_col_wrap=3,
                  facet_row_spacing=0.18, facet_col_spacing=0.06, height=520, custom_data=["trips", "year_month"],
                  category_orders={"borough": BOROUGHS, "year_month": months},
                  line_dash_map={before: "dot", after: "solid"}, color_discrete_sequence=[TYPE_COLORS[taxi_type]],
                  labels={"share": "", "hour_of_day": "", "year_month": "Month"})
    fig.update_traces(hovertemplate="%{customdata[1]}, %{x}:00<br>%{y:.2f}% of trips<br>"
                                    "%{customdata[0]:,.0f} trips<extra></extra>")
    fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1], font_size=15))
    fig.update_yaxes(matches=None, showticklabels=True, rangemode="tozero", ticksuffix="%")
    fig.update_xaxes(dtick=6, showticklabels=True)
    fig.update_layout(legend={"orientation": "h", "y": 1.2, "x": 0})
    st.plotly_chart(fig, width="stretch")

    of_type = hours[(hours["year_month"] == after) & (hours["taxi_type"] == taxi_type)]
    unmapped = of_type.loc[~of_type["borough"].isin(BOROUGHS), "trips"].sum() / of_type["trips"].sum()
    st.caption("This type's share of all trips picked up in that borough and hour, New York time. "
               "**Each borough has its own scale.** "
               f"Not shown: {unmapped:.1%} of this type's {after} trips, which have no pickup borough or start "
               "outside the city.")


def show_map(zone_trips: pd.DataFrame, taxi_type: str, month: str) -> None:
    st.header(f"{TYPES[taxi_type]}: share by pickup zone, {month}")
    geojson = load_zones()
    names = {f["properties"][ZONE_ID_PROPERTY]: f["properties"]["zone"] for f in geojson["features"]}
    df = shares(zone_trips[zone_trips["year_month"] == month].dropna(subset=["pickup_location_id"]),
                ["pickup_location_id"])
    df = df[(df["taxi_type"] == taxi_type) & (df["total"] >= MIN_ZONE_TRIPS)]
    df = df.assign(zone_id=df["pickup_location_id"].astype(int).astype(str))
    df = df.assign(zone=df["zone_id"].map(names))
    dark = st.context.theme.type == "dark"
    fig = px.choropleth_map(df, geojson=geojson, locations="zone_id", featureidkey=f"properties.{ZONE_ID_PROPERTY}",
                            color="share", center=MAP_CENTER, zoom=9.3, opacity=0.8, height=620,
                            map_style="carto-darkmatter" if dark else "carto-positron",
                            custom_data=["zone", "trips", "total"])
    fig.update_traces(hovertemplate="%{customdata[0]}<br>%{z:.2f}% of trips<br>"
                                    "%{customdata[1]:,.0f} of %{customdata[2]:,.0f}<extra></extra>")
    fig.update_layout(coloraxis_colorbar={"title": "Share", "ticksuffix": "%"})
    st.plotly_chart(fig, width="stretch")
    st.caption(f"Zones with fewer than {MIN_ZONE_TRIPS} trips in the month are left blank.")


def show_table(hours: pd.DataFrame, month: str) -> None:
    st.header(f"Exact numbers, {month}")
    monthly = hours[hours["year_month"] == month]
    df = shares(pd.concat([monthly, monthly.assign(borough=ALL)]), ["borough"])
    table = df.pivot(index="borough", columns="taxi_type", values=["share", "trips"])
    order = [b for b in [ALL, *BOROUGHS, "Newark Airport", "Outside NYC", "Unknown"] if b in table.index]
    table = table.loc[order, [(value, t) for value in ("share", "trips") for t in TYPES]]
    table.columns = [f"{t} {'%' if value == 'share' else 'trips'}" for value, t in table.columns]
    st.dataframe(table, width="stretch", column_config={
        c: st.column_config.NumberColumn(format="%.2f%%" if c.endswith("%") else "localized") for c in table.columns})
    st.caption(f"Unknown: the trip has no pickup zone. {FHV_NOTE}")


@st.fragment(run_every=REFRESH_SECONDS)  # an open page also picks up new files
def show_charts() -> None:
    try:
        hours, zone_trips, updated_at = load_data()
    except (OSError, ValueError, KeyError) as e:  # unreachable, or not the files we expect
        print(f"[DASHBOARD] {DATA_URL} not usable: {e!r}")
        st.error("The pipeline's data cannot be reached right now. This page retries every few minutes.")
        return
    months = sorted(hours["year_month"].unique())
    if not months:
        st.info("No month has all four trip types yet.")
        return
    st.caption(f"Updated {pd.Timestamp(updated_at):%d %b %Y %H:%M} UTC. Latest month with all four types: "
               f"{months[-1]}. TLC publishes a month 4 to 6 weeks after it ends.")

    show_trend(hours)

    st.divider()
    left, right = st.columns(2)
    taxi_type = left.radio("Trip type", list(TYPES), format_func=TYPES.get, horizontal=True)
    before = after = months[-1]
    if len(months) > 1:
        # By default the first year against the latest, in the same calendar month, so that seasons do not mislead.
        same_month = [m for m in months if m[5:] == months[-1][5:]]
        before, after = right.select_slider("Compare two months", options=months, value=(same_month[0], months[-1]))
    show_borough_hour(hours, taxi_type, before, after)
    show_map(zone_trips, taxi_type, after)
    show_table(hours, after)


def main() -> None:
    st.set_page_config(page_title="NYC trip share by type", layout="wide")
    st.title("Who carries New York's trips?")
    st.markdown("How does each TLC service type's **share of monthly trips** vary by pickup borough and hour of day, "
                "and how has that changed over time?")
    show_charts()


main()
