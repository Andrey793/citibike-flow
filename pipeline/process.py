"""On-demand import -> dbt build/tests -> publish. No downloads or scheduler."""

import argparse
import json
import logging
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

import pandas as pd
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from feature_storage import restore_time_bins
from pipeline.files import month_start

log = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[1]


def month_bounds(value):
    start = pd.Timestamp(month_start(value))
    return start, start + pd.DateOffset(months=1)


def create_inputs(client, database):
    client.command(f"CREATE DATABASE {database}")
    for table, columns in {
        "input_flows": "station_id String, bin DateTime('UTC'), inflow UInt64, outflow UInt64",
        "input_routes": "day Date, start_station_id String, end_station_id String, rides UInt64",
        "input_trips": "source_order UInt64, ride_id String, start_station_id Nullable(String), end_station_id Nullable(String), started_at Nullable(String), ended_at Nullable(String)",
    }.items():
        # Append/read-once staging needs no indexes or background part merges.
        # dbt builds the sorted MergeTree tables used for analytical lookups.
        client.command(f"CREATE TABLE {database}.{table} ({columns}) ENGINE = Log")


def import_processed(client, database, path, start, end):
    """Stream dense Parquet; keep nonzero bins plus one anchor per station."""
    seen = set()
    inserted = 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=200_000, columns=[
        "station_id", "year", "month", "date", "hour", "minute", "inflow", "outflow",
    ]):
        frame = batch.to_pandas()
        frame["bin"] = restore_time_bins(frame)
        if not frame.bin.ge(start).all() or not frame.bin.lt(end).all():
            raise ValueError("Count file contains rows outside the selected month.")
        frame["station_id"] = frame.station_id.astype("string")
        if frame.station_id.isna().any():
            raise ValueError("Count file contains a missing station ID.")
        anchors = ~frame.station_id.isin(seen) & ~frame.station_id.duplicated()
        seen.update(frame.station_id.unique())
        kept = frame.loc[anchors | frame.inflow.ne(0) | frame.outflow.ne(0),
                         ["station_id", "bin", "inflow", "outflow"]].copy()
        for flow in ("inflow", "outflow"):
            if kept[flow].isna().any() or (kept[flow] < 0).any() or (kept[flow] % 1 != 0).any():
                raise ValueError(f"Invalid {flow} counts.")
        # Source files store NYC wall-clock bins without an offset. Keep those
        # calendar values unchanged in UTC-typed storage; do not timezone-shift.
        kept["bin"] = kept.bin.dt.tz_localize("UTC")
        if not kept.empty:
            client.insert_df(f"{database}.input_flows", kept)
            inserted += len(kept)
    if not seen:
        raise ValueError("The historical count file is empty.")
    log.info("Imported %s sparse bins for %s stations", f"{inserted:,}", len(seen))


def import_routes(client, database, directory, start, end, include_current=True):
    prefix = start.strftime("%Y%m")
    current = directory / f"{prefix}_routes.parquet"
    if include_current and not current.exists():
        raise FileNotFoundError(f"Missing {current}; use --source raw or create the route cache first.")
    # New automated raw builds preserve complete archive routes in ClickHouse.
    # Prefer those versions over an older file cache for the same source month.
    from pipeline.database import catalog_database, identifier
    ready_routes = {}
    if client.query(f"EXISTS TABLE {catalog_database()}.history_sources").first_row[0]:
        rows = client.query(f"""
            SELECT r.history_month, r.build_database FROM {catalog_database()}.ready_history r
            INNER JOIN {catalog_database()}.history_sources s USING build_database
            WHERE s.source_kind = 'raw' AND r.history_month < {{month:Date}}
            ORDER BY r.ready_at, r.build_database
        """, parameters={"month":start.date()}).result_rows
        for month, build in rows:
            ready_routes[month.strftime("%Y%m")] = identifier(build)
    for build in ready_routes.values():
        client.command(f"""INSERT INTO {database}.input_routes
            SELECT day,start_station_id,end_station_id,rides FROM {build}.archive_routes
            WHERE day >= {{start:Date}} AND day < {{end:Date}}
        """,parameters={"start":start.date(),"end":end.date()})
    # Match the existing pipeline: older available archives can contain rides
    # ending this month; later archives remain unavailable, even if backdated.
    for path in sorted(directory.glob("??????_routes.parquet")):
        if path.name[:6] > prefix or path.name[:6] in ready_routes or (not include_current and path == current):
            continue
        scanner = ds.dataset(path).scanner(
            filter=(ds.field("day") >= start.to_pydatetime()) & (ds.field("day") < end.to_pydatetime()),
            columns=["day", "start_station_id", "end_station_id", "rides"], batch_size=100_000,
        )
        for batch in scanner.to_batches():
            frame = batch.to_pandas()
            if frame.empty:
                continue
            frame["day"] = pd.to_datetime(frame.day).dt.date
            if frame.isna().any().any() or (frame.rides < 0).any() or (frame.rides % 1 != 0).any():
                raise ValueError(f"Invalid route counts in {path}.")
            for key in ("start_station_id", "end_station_id"):
                frame[key] = frame[key].astype(str)
            client.insert_df(f"{database}.input_routes", frame)


def import_raw(client, database, directory, start, paths=None):
    paths = sorted(paths if paths is not None else directory.glob(f"{start:%Y%m}-citibike-tripdata*.csv"))
    if not paths:
        raise FileNotFoundError(f"No extracted trip CSV files for {start:%Y-%m} in {directory}.")
    columns = ["ride_id", "start_station_id", "end_station_id", "started_at", "ended_at"]
    position = 0
    for path in paths:
        log.info("Importing %s", path.name)
        for frame in pd.read_csv(path, usecols=columns, dtype="string", chunksize=100_000):
            if frame.ride_id.isna().any():
                raise ValueError(f"Missing ride_id in {path}.")
            frame = frame[columns].astype(object).where(frame[columns].notna(), None)
            frame.insert(0, "source_order", range(position, position + len(frame)))
            client.insert_df(f"{database}.input_trips", frame)
            position += len(frame)
    if position == 0:
        raise ValueError("The raw archive contains no trips.")
    log.info("Imported %s raw rows; dbt will deduplicate ride IDs", f"{position:,}")


def run_dbt(database, month, source, artifact_dir):
    import os
    env = {**os.environ, "DBT_SCHEMA": database, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    artifact_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run([
        sys.executable, "-m", "dbt.cli.main", "build",
        "--project-dir", str(ROOT / "processing" / "dbt"),
        "--profiles-dir", str(ROOT / "processing" / "dbt"),
        "--target-path", str(artifact_dir / "target"),
        "--log-path", str(artifact_dir / "logs"),
        "--vars", json.dumps({"history_month": month, "input_kind": source}),
    ], check=True, env=env)


def process_month(month, source="auto", processed_dir="data/processed", raw_dir="data/raw/extracted",
                  artifact_dir="data/builds"):
    # Manual runs and Airflow use exactly the same three stages.
    from pipeline.stages import prepare, transform, publish
    manifest_path = Path(artifact_dir).resolve() / f"manual_{uuid4().hex}" / "build.json"
    started = time.monotonic()
    try:
        prepare(month,manifest_path,processed_dir=processed_dir,raw_dir=raw_dir,source=source)
        transform(manifest_path)
        result = publish(manifest_path)
        log.info("READY month=%s database=%s elapsed_seconds=%.1f",month,result["database"],time.monotonic()-started)
        return result["database"]
    except Exception:
        log.exception("Processing failed; inspect %s. No incomplete build was published.",manifest_path)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True, help="Historical source month, YYYY-MM")
    parser.add_argument("--source", choices=["auto", "processed", "raw"], default="auto")
    parser.add_argument("--processed-dir", default="data/processed")
    parser.add_argument("--raw-dir", default="data/raw/extracted")
    parser.add_argument("--artifact-dir", default="data/builds")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    process_month(args.month, args.source, args.processed_dir, args.raw_dir, args.artifact_dir)


if __name__ == "__main__":
    main()
