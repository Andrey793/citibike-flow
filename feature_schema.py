"""Feature names and compact types shared by preprocessing and training."""

CALENDAR_DTYPES = {
    "year": "uint16", "month": "uint8", "date": "uint8",
    "weekday": "uint8", "hour": "uint8", "minute": "uint8",
}
AVERAGE_COLUMNS = ("prev_month_avg_inflow_50min", "prev_month_avg_outflow_50min")
ACTIVITY_DTYPES = {
    "network_outflow_prev_month": "float32",
    "station_inflow_prev_month": "float32",
    "station_outflow_prev_month": "float32",
    "station_inflow_last7d_prev_month": "float32",
    "station_outflow_last7d_prev_month": "float32",
    "neighbor_inflow_prev_month": "float32",
    "neighbor_outflow_prev_month": "float32",
    "neighbor_inflow_last7d_prev_month": "float32",
    "neighbor_outflow_last7d_prev_month": "float32",
    # Float32 permits NaN when the previous month's archive is unavailable.
    "incoming_neighbor_count_prev_month": "float32",
}
COMPACT_DTYPES = {
    **CALENDAR_DTYPES, **dict.fromkeys(AVERAGE_COLUMNS, "float32"), **ACTIVITY_DTYPES,
}
# Keep stored files compatible. The training loader packs these integral totals
# into Arrow-backed nullable integers, retaining missing history in bitmaps.
# It falls back to floating point if future totals exceed the integer's range.
COUNT_TRAINING_DTYPES = {
    name: "uint8[pyarrow]" if name == "incoming_neighbor_count_prev_month" else "uint16[pyarrow]"
    for name in ACTIVITY_DTYPES if name != "network_outflow_prev_month"
}
FEATURE_COLUMNS = ["station_id", *COMPACT_DTYPES]
