"""Compact DataFrame loading for ordinary in-memory model training."""

from pathlib import Path


from feature_schema import COMPACT_DTYPES, COUNT_TRAINING_DTYPES, FEATURE_COLUMNS


def station_vocabulary(files, batch_size=200_000):
    """Learn string IDs from training files only, without loading feature rows."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    stations = set()
    for path in files:
        previous = None
        with pq.ParquetFile(path) as reader:
            for batch in reader.iter_batches(columns=["station_id"],batch_size=batch_size):
                values = batch.column(0)
                if pa.types.is_dictionary(values.type):
                    dictionary = values.dictionary
                    if previous is not None and dictionary.equals(previous):
                        continue
                    previous = dictionary
                    values = dictionary
                else:
                    values = values.unique()
                stations.update(str(value) for value in values.to_pylist() if value is not None)
    return sorted(stations)


def select_month_files(directory, year, months):
    """Require every requested monthly Parquet file, in chronological order."""
    months = sorted(set(months))
    if not months or any(month < 1 or month > 12 for month in months):
        raise ValueError("Select at least one month between 1 and 12.")
    files = [Path(directory) / f"{year:04d}{month:02d}_features.parquet" for month in months]
    missing = [path.name for path in files if not path.is_file()]
    if missing:
        raise FileNotFoundError(f"Missing feature files: {', '.join(missing)}")
    return files


def load_feature_files(files, target, station_ids=None, batch_size=500_000, max_rows=None, expected_year=None):
    """Load all selected rows into one DataFrame with compact, separate columns.

    The read buffer bounds temporary loading copies; the returned table and the
    model's Dataset reside in RAM. A supplied station vocabulary maps previously
    unseen stations to missing values instead of assigning unrelated codes.
    Count columns use Arrow chunks with packed missing-value bitmaps. These
    chunks all stay in RAM; no external-memory training cache is involved.
    """
    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq

    files = [Path(path) for path in files]
    if not files:
        raise ValueError("No feature files selected.")
    if target not in ("inflow", "outflow"):
        raise ValueError("Target must be inflow or outflow.")
    if batch_size <= 0 or (max_rows is not None and max_rows <= 0):
        raise ValueError("batch_size and max_rows must be positive.")

    total_rows = 0
    target_dtypes = []
    # Inspect Parquet statistics without loading another copy of the year.
    # Unknown ranges and large future totals are widened instead of wrapping
    # or being silently truncated.
    count_maxima = dict.fromkeys(COUNT_TRAINING_DTYPES, 0)
    unknown_ranges = set()
    for path in files:
        with pq.ParquetFile(path) as reader:
            missing = set(FEATURE_COLUMNS + [target]) - set(reader.schema_arrow.names)
            if missing:
                raise ValueError(
                    f"{path.name} is missing columns: {sorted(missing)}. "
                    "Rebuild incomplete feature files with process_all_months()."
                )
            total_rows += reader.metadata.num_rows
            target_dtypes.append(reader.schema_arrow.field(target).type.to_pandas_dtype())
            for name in COUNT_TRAINING_DTYPES:
                index = reader.schema_arrow.names.index(name)
                for row_group in range(reader.metadata.num_row_groups):
                    stats = reader.metadata.row_group(row_group).column(index).statistics
                    if stats is None or (not stats.has_min_max and stats.null_count != reader.metadata.row_group(row_group).num_rows):
                        unknown_ranges.add(name)
                    elif stats.has_min_max:
                        count_maxima[name] = max(count_maxima[name], stats.max)
    rows = min(total_rows, max_rows) if max_rows is not None else total_rows
    if not rows:
        raise ValueError("The selected feature files contain no rows.")

    fit_stations = station_ids is None
    if fit_stations:
        station_ids = station_vocabulary(files,batch_size)
    else:
        station_ids = list(station_ids)
    if not station_ids:
        raise ValueError("No non-missing training station IDs were found.")

    category_dtype = pd.CategoricalDtype(categories=station_ids)
    codes = np.empty(rows, dtype=pd.Categorical([], dtype=category_dtype).codes.dtype)
    dtypes = dict(COMPACT_DTYPES)
    for name, dtype in COUNT_TRAINING_DTYPES.items():
        maximum = count_maxima[name]
        if name in unknown_ranges or maximum > 2**24:
            dtypes[name] = "float64"
        elif name not in unknown_ranges and maximum <= np.iinfo(pd.api.types.pandas_dtype(dtype).numpy_dtype).max:
            dtypes[name] = dtype
    nullable = {name: pd.api.types.pandas_dtype(dtype) for name, dtype in dtypes.items() if dtype.endswith("[pyarrow]")}
    columns = {name: np.empty(rows, dtype=dtype) for name, dtype in dtypes.items() if name not in nullable}
    count_chunks = {name: [] for name in nullable}
    columns[target] = np.empty(rows, dtype=np.result_type(*target_dtypes))
    position = unknown_rows = 0
    used_files = []
    file_rows = []
    for path in files:
        if position == rows:
            break
        used_files.append(str(path))
        file_start = position
        with pq.ParquetFile(path) as reader:
            for batch in reader.iter_batches(columns=FEATURE_COLUMNS + [target], batch_size=batch_size):
                count = min(batch.num_rows, rows - position)
                frame = batch.slice(0, count).to_pandas()
                if expected_year is not None and not frame["year"].eq(expected_year).all():
                    raise ValueError(f"{path.name} contains rows outside {expected_year}.")
                labels = frame["station_id"].astype("string")
                if labels.isna().any():
                    raise ValueError(f"{path.name} contains a missing station ID.")
                batch_codes = category_dtype.categories.get_indexer(labels)
                unknown_rows += int((batch_codes < 0).sum())
                if fit_stations and unknown_rows:
                    raise ValueError(f"{path.name} contains an unrecognized training station ID.")
                stop = position + count
                codes[position:stop] = batch_codes
                for name in (*COMPACT_DTYPES, target):
                    values = frame[name].to_numpy(dtype="float64", na_value=np.nan) if name in nullable else frame[name].to_numpy()
                    if name in COUNT_TRAINING_DTYPES:
                        known = values[~pd.isna(values)]
                        if (
                            not np.isfinite(known).all() or (known < 0).any()
                            or (known != np.floor(known)).any()
                            or (name == "incoming_neighbor_count_prev_month" and (known > 3).any())
                        ):
                            raise ValueError(f"{name} must contain nonnegative integer counts or missing values.")
                    if name in nullable:
                        # Arrow validates the integer conversion and packs nulls
                        # into one bit per row, retaining zeros as ordinary data.
                        count_chunks[name].append(pa.array(values, type=nullable[name].pyarrow_dtype, from_pandas=True, safe=True))
                        continue
                    buffer = columns[name]
                    if np.issubdtype(buffer.dtype, np.integer):
                        limits = np.iinfo(buffer.dtype)
                        if (
                            not np.isfinite(values).all() or (values < limits.min).any()
                            or (values > limits.max).any() or (values != np.floor(values)).any()
                        ):
                            raise ValueError(f"{name} values do not fit {buffer.dtype}.")
                    buffer[position:stop] = values
                position = stop
                del frame, batch_codes, labels
                if position == rows:
                    break
        file_rows.append({"path": str(path), "rows": position - file_start})
        print(f"Loaded {position:,}/{rows:,} rows ({path.name})", flush=True)

    frame = pd.DataFrame({
        "station_id": pd.Categorical.from_codes(codes, dtype=category_dtype),
        **columns,
        **{name: pd.arrays.ArrowExtensionArray(pa.chunked_array(chunks, type=nullable[name].pyarrow_dtype)) for name, chunks in count_chunks.items()},
    }, columns=FEATURE_COLUMNS + [target], copy=False)
    return frame, {
        "files": used_files, "file_rows": file_rows,
        "available_rows": total_rows, "rows": rows, "station_ids": station_ids,
        "unknown_station_rows": unknown_rows,
        "dtypes": frame.dtypes.astype(str).to_dict(),
        "dataframe_bytes": int(frame.memory_usage(index=True, deep=True).sum()),
    }


def to_lightgbm_table(frame):
    """Expose numeric columns to LightGBM through its native Arrow interface.

    Keep the loader's shared station vocabulary: categories become their fixed
    integer codes, with unseen stations represented by null. Use this adapter
    for training and prediction; LightGBM's pandas path rejects Arrow dtypes.
    The saved model's metadata supplies `station_ids` for subsequent loads.
    """
    import pandas as pd
    import pyarrow as pa

    if not isinstance(frame["station_id"].dtype, pd.CategoricalDtype):
        raise ValueError("station_id must use the training station categories from load_feature_files().")
    codes = frame["station_id"].cat.codes
    columns = {"station_id": pa.array(codes, mask=codes.lt(0))}
    for name in FEATURE_COLUMNS[1:]:
        columns[name] = pa.array(frame[name], from_pandas=True)
    return pa.table(columns)
