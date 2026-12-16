from html import escape
import logging
import os

import folium
from streamlit_folium import st_folium

import streamlit as st
from confluent_kafka import KafkaException

from services import get_producer, get_reply_receiver, load_station_catalog, nyc_now, submit_request

logging.basicConfig(level=logging.INFO, 
                    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("front_end")

REQUEST_TIMEOUT_SECONDS = 30

@st.fragment(run_every="1s")
def show_nyc_clock():
    now = nyc_now()
    st.metric("New York time", now.strftime("%H:%M:%S"))
    st.caption(now.strftime("%A, %B %d, %Y · %Z (UTC%z)"))


def select_station_from_map(stations):
    """Component callbacks run before the station picker is rendered again."""
    event = st.session_state.get("station_map") or {}
    station_id = event.get("last_object_clicked_tooltip")
    if station_id in stations:
        st.session_state["start_station_id"] = station_id


def build_map(stations, selected_id):
    selected = stations[selected_id]
    station_map = folium.Map(
        location=[float(selected["latitude"]), float(selected["longitude"])],
        zoom_start=13,
        tiles="OpenStreetMap",
        control_scale=True,
        prefer_canvas=True,  # Draw thousands of station circles without thousands of SVG nodes.
    )
    # Hide the Leaflet flag icon while keeping the attribution links visible.
    station_map.get_root().header.add_child(folium.Element(
        "<style>.leaflet-attribution-flag { display: none !important; }</style>"
    ))
    for station_id, station in stations.items():
        selected_marker = station_id == selected_id
        folium.CircleMarker(
            location=[float(station["latitude"]), float(station["longitude"])],
            radius=10 if selected_marker else 6,
            color="#2563eb" if selected_marker else "#64748b",
            fill=True,
            fill_opacity=0.9,
            tooltip=station_id,
            popup=folium.Popup(
                f"<b>{escape(station['name'])}</b><br>Station {escape(station_id)}",
                max_width=260,
            ),
        ).add_to(station_map)
    return station_map

def display_prediction(pred):
    if "predicted_available" in pred:
        current, future = st.columns(2)
        current.metric("Available bikes · latest observation", f"{pred['current_available']:.0f}")
        future.metric("Expected available bikes · target time", f"{pred['predicted_available']:.1f}")
        st.caption(f"Availability reported at {pred['availability_reported_at']}")
        st.caption("Estimate from live inventory and predicted trips; rebalancing and service changes may affect availability.")
    inflow, outflow = st.columns(2)
    inflow.metric("Expected arrivals · selected period", f"{pred['inflow']:.2f}")
    outflow.metric("Expected departures · selected period", f"{pred['outflow']:.2f}")
    if "forecast_start" in pred and "forecast_end" in pred:
        st.caption(f"Forecast interval: {pred['forecast_start']} → {pred['forecast_end']}")
    if "history_month" in pred:
        st.caption(f"Historical data: {pred['history_month']} · Model: {pred.get('model_version', 'unknown')}")


@st.fragment(run_every="0.5s")
def show_prediction(selected_id, stations, horizon_minutes):
    """Service Kafka and redraw only this session's request controls and result."""
    try:
        producer = get_producer()
        receiver = get_reply_receiver()
    except (KafkaException, ValueError, RuntimeError) as error:
        logger.exception("Cannot initialize Kafka clients")
        st.error(f"Cannot connect the forecast client: {error}")
        return

    # Poll even before the first request to establish the reply subscription.
    responses = receiver.poll_responses()
    producer_error = None
    try:
        producer.poll(0)
    except (KafkaException, RuntimeError) as error:
        producer_error = str(error)
        logger.error("Cannot service producer events: %s", error)

    job = st.session_state.get("forecast_request")
    if job is not None:
        job.advance(responses, timeout_seconds=REQUEST_TIMEOUT_SECONDS)
        if job.status == "waiting" and producer_error:
            job.status, job.error = "failed", f"Kafka producer error: {producer_error}"
    waiting = job is not None and job.status == "waiting"
    clicked = st.button(
        "Request forecast", type="primary", use_container_width=True,
        disabled=not receiver.ready or waiting or producer_error is not None,
    )
    if clicked and receiver.ready and not waiting and producer_error is None:
        job = submit_request(producer, selected_id, horizon_minutes)
        st.session_state["forecast_request"] = job

    if not receiver.ready:
        st.info("Connecting to the forecast reply channel…")
    if receiver.error:
        st.warning(f"Reply connection: {receiver.error}")
    if producer_error:
        st.error(f"Request connection: {producer_error}")
    if job is None:
        if receiver.ready:
            st.caption("Ready to request a forecast.")
        return

    request = job.request
    station_id = request["start_station_id"]
    name = stations.get(station_id, {}).get("name", station_id)
    st.caption(f"Forecast for {station_id} · {name}")
    st.caption(f"Requested at {request['requested_at']} · {request['timezone']}")
    st.caption(f"Selected period: {request.get('horizon_minutes',5)} minutes · full future five-minute bins")
    if job.status == "waiting":
        st.info("Waiting for prediction…")
    elif job.status == "ready":
        display_prediction(job.answer)
    elif job.status == "timed_out":
        st.warning(job.error)
    elif job.status == "failed":
        st.error(job.error)
    with st.expander("Request details"):
        st.json({**request, "status": job.status, "error": job.error})


def show_forecast():
    try:
        stations = load_station_catalog()
    except ValueError as error:
        st.error(str(error))
        if st.button("Retry station catalog"):
            load_station_catalog.clear()
            st.rerun()
        return
    if not stations:
        st.error("No stations are available in the station catalog.")
        return

    controls, map_column = st.columns([1, 2.4], gap="large")
    if st.session_state.get("start_station_id") not in stations:
        st.session_state["start_station_id"] = next(iter(sorted(stations)))
    with controls:
        selected_id = st.selectbox(
            "Start station ID",
            options=sorted(stations),
            format_func=lambda station_id: f"{station_id} · {stations[station_id]['name']}",
            key="start_station_id",
        )
        st.caption("Search by station ID or name, or click a station on the map.")
        show_nyc_clock()
        horizon = st.selectbox("Forecast period", options=list(range(5,61,5)),
                               format_func=lambda minutes:f"{minutes} minutes", key="horizon_minutes")
        st.caption("Use complete bins starting at the next boundary. For example, 30 minutes at 10:12 forecasts 10:15–10:45.")
        show_prediction(selected_id, stations, horizon)

    with map_column:
        selected = stations[selected_id]
        st_folium(
            build_map(stations, selected_id),
            key="station_map",
            height=540,
            use_container_width=True,
            center=(float(selected["latitude"]), float(selected["longitude"])),
            returned_objects=["last_object_clicked_tooltip"],
            on_change=lambda: select_station_from_map(stations),
        )
    if st.button("Refresh station catalog"):
        load_station_catalog.clear()
        st.rerun()

def main():
    st.set_page_config(page_title="NYC Bike Availability", page_icon="🚲", layout="wide")
    st.title("NYC Bike Availability")
    st.caption("Choose a station and period to estimate how many bikes will be available.")
    if os.getenv("CLICKHOUSE_URL"):
        from history import show_history
        forecast, history = st.tabs(["Forecast", "Request history"])
        with forecast:
            show_forecast()
        with history:
            show_history()
    else:
        show_forecast()


if __name__ == "__main__":
    main()
