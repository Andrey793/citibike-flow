"""Compact monthly Parquet files and the observed counts used to build features."""

from pathlib import Path
import tempfile

import numpy as np
import pandas as pd

from feature_schema import ACTIVITY_DTYPES, AVERAGE_COLUMNS, CALENDAR_DTYPES

FLOW_COLUMNS = ["outflow", "inflow"]


def restore_time_bins(data):
    """Widen small integers before timestamp arithmetic to avoid overflow."""
    parts = data[["year", "month", "date"]].rename(columns={"date": "day"}).astype("int32")
    minutes = data["hour"].astype("uint16") * 60 + data["minute"].astype("uint16")
    return pd.to_datetime(parts) + pd.to_timedelta(minutes, unit="min")


def infer_count_dtypes(data):
    """Choose unsigned count types, rejecting negative or fractional counts."""
    dtypes = {}
    for column in FLOW_COLUMNS:
        values = data[column].dropna()
        if not values.empty and (
            not np.isfinite(values).all() or (values < 0).any() or (values % 1 != 0).any()
        ):
            raise ValueError(f"{column} must contain nonnegative integer counts.")
        maximum = int(values.max()) if not values.empty else 0
        for dtype in ("uint8", "uint16", "uint32", "uint64"):
            if maximum <= np.iinfo(dtype).max:
                dtypes[column] = dtype
                break
        else:
            raise ValueError(f"{column} exceeds the uint64 range.")
    return dtypes


def compact_time_series(data, station_ids=None, count_dtypes=None):
    """Normalize a monthly table to categorical IDs and compact numeric columns."""
    result = data.copy()
    if "bin" in result:
        bins = pd.to_datetime(result.pop("bin"))
        if bins.isna().any() or not bins.eq(bins.dt.floor("5min")).all():
            raise ValueError("bin must contain complete five-minute timestamps.")
        for name, values in {
            "year": bins.dt.year, "month": bins.dt.month, "date": bins.dt.day,
            "weekday": bins.dt.weekday, "hour": bins.dt.hour, "minute": bins.dt.minute,
        }.items():
            result[name] = values
    for name, (low, high) in {
        "year": (1, 65535), "month": (1, 12), "date": (1, 31),
        "weekday": (0, 6), "hour": (0, 23), "minute": (0, 59),
    }.items():
        values = result[name]
        if values.isna().any() or not values.between(low, high).all() or (values % 1 != 0).any():
            raise ValueError(f"Invalid calendar values in {name}.")

    labels = result["station_id"].astype("string")
    station_ids = station_ids if station_ids is not None else sorted(labels.dropna().unique())
    categories = pd.Index(station_ids, dtype="string")
    codes = categories.get_indexer(labels)
    if (codes < 0).any():
        raise ValueError("Every station must be present in station_ids.")
    result["station_id"] = pd.Categorical.from_codes(codes, categories=categories)
    required = infer_count_dtypes(result)
    count_dtypes = count_dtypes if count_dtypes is not None else required
    for name, dtype in count_dtypes.items():
        if not result.empty and result[name].max() > np.iinfo(dtype).max:
            raise ValueError(f"{name} does not fit in {dtype}.")
    features = [name for name in (*AVERAGE_COLUMNS, *ACTIVITY_DTYPES) if name in result]
    for name in features:
        values = result[name].dropna()
        if not values.empty and (
            not np.isfinite(values).all() or values.abs().max() > np.finfo(np.float32).max
        ):
            raise ValueError(f"{name} does not fit in float32.")
        if name == "incoming_neighbor_count_prev_month" and not values.empty and (
            not values.between(0, 3).all() or (values % 1 != 0).any()
        ):
            raise ValueError("incoming_neighbor_count_prev_month must be an integer from zero to three.")
    dtypes = {
        **CALENDAR_DTYPES, **count_dtypes,
        **{name: ACTIVITY_DTYPES.get(name, "float32") for name in features},
    }
    columns = ["station_id", *CALENDAR_DTYPES, *FLOW_COLUMNS, *features]
    return result[columns].astype(dtypes)


def write_compact_frames(frames, output_path, station_ids, count_dtypes, feature_columns=()):
    """Write one calendar month atomically, using large Parquet row groups."""
    output_path = Path(output_path)
    if output_path.suffix.lower() != ".parquet":
        raise ValueError("Processed outputs must use a .parquet path.")
    pieces = list(frames)
    data = pd.concat(pieces, ignore_index=True) if pieces else pd.DataFrame(
        columns=["station_id", *CALENDAR_DTYPES, *FLOW_COLUMNS, *feature_columns]
    )
    del pieces
    data = compact_time_series(data, station_ids, count_dtypes)
    return write_parquet_atomic(data, output_path)


def write_parquet_atomic(data, output_path):
    """Publish a complete Parquet file, preserving the previous file on failure."""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=output_path.parent, suffix=".parquet", delete=False) as handle:
        temporary = Path(handle.name)
    try:
        data.to_parquet(
            temporary, engine="pyarrow", index=False, compression="zstd",
            row_group_size=1_000_000,
        )
        temporary.replace(output_path)
    finally:
        temporary.unlink(missing_ok=True)
    return output_path


def find_processed_months(directory):
    """Choose filled counts when available, otherwise use a feature file's counts."""
    files = {}
    for ending in ("_filled.parquet", "_features.parquet"):
        for path in sorted(Path(directory).glob(f"*{ending}")):
            prefix = path.name[:-len(ending)]
            if len(prefix) == 6 and prefix.isdigit() and 1 <= int(prefix[4:]) <= 12:
                files.setdefault((int(prefix[:4]), int(prefix[4:])), path)
    return files


def read_processed_flows(path, cache=None):
    """Read one month's base counts; retain active bins and each station's first bin.

    The first bin keeps all-zero stations observed. fill_month_bins() restores
    their complete zero grids before historical averages are calculated.
    """
    path = Path(path)
    if cache is not None and path in cache:
        return cache[path]
    data = pd.read_parquet(path, columns=["station_id", *CALENDAR_DTYPES, *FLOW_COLUMNS])
    first_bin = data["date"].eq(1) & data["hour"].eq(0) & data["minute"].eq(0)
    keep = data["inflow"].ne(0) | data["outflow"].ne(0) | first_bin
    data = data.loc[keep].copy()
    data["station_id"] = data["station_id"].astype("string")
    data["bin"] = restore_time_bins(data)
    result = data[["station_id", "bin", *FLOW_COLUMNS]].astype(infer_count_dtypes(data))
    if cache is not None:
        cache[path] = result
    return result
