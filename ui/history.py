"""Read the shared prediction history using ClickHouse's HTTP interface."""

import base64
import json
import os
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import streamlit as st


def fetch_history(station="", horizon=0, days=1):
    # Values are bound parameters, including text entered by a visitor.
    query = """
        SELECT recorded_at, request_id, station_id, status, horizon_minutes,
               current_available, predicted_available, inflow, outflow,
               history_month, model_version, round(duration_ms, 1) AS duration_ms,
               error_category
        FROM bike_monitoring.inference_requests
        WHERE recorded_at >= now() - toIntervalDay({days:UInt8})
          AND ({station:String} = '' OR station_id = {station:String})
          AND ({horizon:UInt8} = 0 OR horizon_minutes = {horizon:UInt8})
        ORDER BY recorded_at DESC LIMIT 100 FORMAT JSON
    """
    parameters = urlencode({"param_station":station, "param_horizon":horizon,
                            "param_days":days, "max_execution_time":5})
    credentials = f"{os.environ['CLICKHOUSE_HISTORY_USER']}:{os.environ['CLICKHOUSE_HISTORY_PASSWORD']}"
    request = Request(os.environ["CLICKHOUSE_URL"].rstrip("/")+"/?"+parameters,
                      data=query.encode(), headers={
                          "Authorization":"Basic "+base64.b64encode(credentials.encode()).decode(),
                          "Content-Type":"text/plain; charset=utf-8"})
    with urlopen(request, timeout=8) as response:
        return json.load(response)["data"]


@st.fragment(run_every="10s")
def show_history():
    st.caption("Shared request history from ClickHouse · timestamps in UTC · refreshes every 10 seconds. "
               "New requests may take a few seconds to appear.")
    period, station_filter, horizon_filter = st.columns(3)
    days = period.selectbox("History period", [1, 7, 30], format_func=lambda value:f"Last {value} days")
    station = station_filter.text_input("Station ID filter", max_chars=128).strip()
    horizon = horizon_filter.selectbox("Period filter", [0, *range(5, 61, 5)],
                                     format_func=lambda value:f"{value} minutes" if value else "All periods")
    st.button("Refresh history")
    try:
        rows = fetch_history(station, horizon, days)
    except (URLError, TimeoutError, ValueError, KeyError) as error:
        st.warning(f"Request history is temporarily unavailable: {error}")
        return
    if not rows:
        st.info("No requests match these filters yet.")
        return
    st.caption("Latest 100 matching requests, including unsuccessful requests. Retained for 30 days.")
    st.dataframe(rows, hide_index=True, use_container_width=True)
