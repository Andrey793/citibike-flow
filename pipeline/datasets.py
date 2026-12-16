"""Export compact training rows from labels and the same dbt serving features."""

import argparse
from datetime import datetime, timedelta, timezone
import logging
import math
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from feature_schema import ACTIVITY_DTYPES, AVERAGE_COLUMNS, FEATURE_COLUMNS
from pipeline.database import availability_path, connect, identifier, ready_builds
from pipeline.files import checksum, fingerprint, month_start, read_json, shift_month, write_json

log = logging.getLogger(__name__)
NYC = ZoneInfo("America/New_York")


def as_utc(value):
    value = datetime.fromisoformat(value) if isinstance(value, str) else value
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def history_segments(month, builds, tracking_started=None):
    """Use an explicit one-month assumption before tracking, real readiness after.

    Simulate issuance five minutes before each target bin. Source calendar bins
    remain naive NYC wall times, matching the original training dataset.
    """
    start = datetime.combine(month_start(month), datetime.min.time())
    end = datetime.combine(month_start(shift_month(month, 1)), datetime.min.time())
    eligible = [b for b in builds if b["month"].strftime("%Y-%m") < month]
    eligible.sort(key=lambda b: (b["month"], as_utc(b["ready_at"]), b["database"]))
    tracking = as_utc(tracking_started).astimezone(NYC).replace(tzinfo=None) if tracking_started else end
    boundaries = {start, end}
    for instant in [tracking, *[as_utc(b["ready_at"]).astimezone(NYC).replace(tzinfo=None) for b in eligible]]:
        # A newly ready build can first be used at the next simulated issuance.
        seconds = (instant - datetime(1970, 1, 1)).total_seconds()
        boundary = datetime(1970, 1, 1) + timedelta(seconds=math.ceil(seconds / 300) * 300 + 300)
        if start < boundary < end:
            boundaries.add(boundary)
    result = []
    points = sorted(boundaries)
    for left, right in zip(points, points[1:]):
        if left < tracking:
            options, policy = eligible, "assumed_previous_month"
        else:
            issued = (left.replace(tzinfo=NYC) - timedelta(minutes=5)).astimezone(timezone.utc)
            options = [b for b in eligible if as_utc(b["ready_at"]) <= issued]
            policy = "observed_readiness"
        history = options[-1] if options else None
        item = {"start": left.isoformat(), "end": right.isoformat(), "policy": policy,
                "history_database": history["database"] if history else None,
                "history_month": history["month"].strftime("%Y-%m") if history else None}
        if result and all(result[-1][k] == item[k] for k in ("policy", "history_database")):
            result[-1]["end"] = item["end"]
        else:
            result.append(item)
    return result


def plan_window(builds, latest_month=None, tracking_started=None, months=12, max_stations=None):
    if not builds:
        raise ValueError("No historical builds are ready. Prepare history first.")
    newest = {}
    for build in sorted(builds, key=lambda b: (as_utc(b["ready_at"]), b["database"])):
        newest[build["month"].strftime("%Y-%m")] = build
    latest = latest_month or max(newest)
    month_start(latest)
    selected = [shift_month(latest, offset) for offset in range(1 - months, 1)]
    missing = [m for m in selected if m not in newest]
    if missing:
        raise ValueError(f"Incomplete rolling window; missing label months: {', '.join(missing)}")
    records = []
    for month in selected:
        segments = history_segments(month, builds, tracking_started)
        if any(s["history_database"] is None for s in segments):
            raise ValueError(f"No usable earlier history for {month}; prepare at least one preceding source month.")
        records.append({"month": month, "labels_database": identifier(newest[month]["database"]), "segments": segments})
    payload = {"schema_version": 1, "months": records, "validation_month": latest,
               "forecast_issue_offset_minutes": 5, "max_stations": max_stations,
               "smoke": bool(max_stations), "features": FEATURE_COLUMNS, "exporter_checksum":checksum(__file__)}
    payload["dataset_id"] = fingerprint(payload)[:20]
    return payload


def export_sql(labels, segment, label_type):
    historical = [*AVERAGE_COLUMNS, *ACTIVITY_DTYPES]
    history = identifier(segment["history_database"]) if segment["history_database"] else None
    feature_select = []
    for name in historical:
        alias = "p" if name in AVERAGE_COLUMNS else "n" if name == "network_outflow_prev_month" else "a"
        feature_select.append(f"toFloat32({alias}.{name}) AS {name}" if history else f"CAST(NULL AS Nullable(Float32)) AS {name}")
    joins = f"""
        LEFT JOIN (SELECT * FROM {history}.serving_activity WHERE station_id IN {{stations:Array(String)}}) a ON g.station_id = a.station_id
        LEFT JOIN (SELECT * FROM {history}.weekday_profiles WHERE station_id IN {{stations:Array(String)}}) p
          ON g.station_id = p.station_id AND toDayOfWeek(g.bin)-1 = p.weekday
          AND toInt32(toHour(g.bin)*12+intDiv(toMinute(g.bin),5)) = p.slot
        CROSS JOIN {history}.network_activity n
    """ if history else ""
    return f"""
        WITH grid AS (
            SELECT arrayJoin({{stations:Array(String)}}) AS station_id,
                   addMinutes(toDateTime({{start:String}}, 'UTC'), toInt32(number)*5) AS bin
            FROM numbers({{bins:UInt64}})
        )
        SELECT g.station_id AS station_id,
               toUInt16(toYear(g.bin)) AS year, toUInt8(toMonth(g.bin)) AS month,
               toUInt8(toDayOfMonth(g.bin)) AS date, toUInt8(toDayOfWeek(g.bin)-1) AS weekday,
               toUInt8(toHour(g.bin)) AS hour, toUInt8(toMinute(g.bin)) AS minute,
               {', '.join(feature_select)},
               to{label_type}(coalesce(l.inflow,0)) AS inflow,
               to{label_type}(coalesce(l.outflow,0)) AS outflow
        FROM grid g
        LEFT JOIN (SELECT * FROM {identifier(labels)}.station_flows
                   WHERE station_id IN {{stations:Array(String)}}) l ON g.station_id=l.station_id AND g.bin=l.bin
        {joins}
        ORDER BY g.station_id, g.bin
    """


def export_month(client, record, directory, max_stations=None):
    labels = identifier(record["labels_database"])
    stations = [r[0] for r in client.query(f"SELECT station_id FROM {labels}.station_activity ORDER BY station_id").result_rows]
    if max_stations:
        stations = stations[:max_stations]
    maximum = client.query(f"SELECT max(greatest(inflow,outflow)) FROM {labels}.station_flows").first_row[0]
    label_type = next(t for bits,t in [(8,"UInt8"),(16,"UInt16"),(32,"UInt32"),(64,"UInt64")] if maximum < 2**bits)
    path = directory / f"{record['month'].replace('-', '')}_features.parquet"
    temporary = path.with_suffix(".parquet.part")
    writer, rows = None, 0
    try:
        for segment in record["segments"]:
            left, right = datetime.fromisoformat(segment["start"]), datetime.fromisoformat(segment["end"])
            bins = int((right-left).total_seconds() // 300)
            for offset in range(0, len(stations), 64):
                parameters = {"stations": stations[offset:offset+64], "start": left.strftime("%Y-%m-%d %H:%M:%S"), "bins": bins}
                with client.query_arrow_stream(export_sql(labels, segment, label_type), parameters=parameters,
                        settings={"join_use_nulls":1,"max_threads":2,"max_block_size":65536,
                                  "max_memory_usage":2000000000,"max_bytes_before_external_sort":256000000}) as reader:
                    for batch in reader:
                        table = pa.Table.from_batches([batch])
                        table = table.set_column(0, "station_id", table["station_id"].dictionary_encode())
                        table = table.select([*FEATURE_COLUMNS, "inflow", "outflow"])
                        if writer is None:
                            writer = pq.ParquetWriter(temporary, table.schema, compression="zstd")
                        writer.write_table(table)
                        rows += len(table)
        if writer is None:
            raise ValueError(f"No training rows exported for {record['month']}.")
        writer.close(); writer = None
        temporary.replace(path)
    finally:
        if writer:
            writer.close()
        temporary.unlink(missing_ok=True)
    log.info("DATASET month=%s rows=%s file=%s", record["month"], f"{rows:,}", path)
    return {**record, "path": str(path.resolve()), "rows": rows, "bytes": path.stat().st_size}


def build_dataset(latest_month=None, root="data/training", tracking_path=None, max_stations=None, months=12, expected_dataset_id=None):
    client = connect()
    try:
        tracking_path = Path(tracking_path) if tracking_path else availability_path()
        tracking = read_json(tracking_path)["started_at"] if Path(tracking_path).exists() else None
        plan = plan_window(ready_builds(client), latest_month, tracking, months, max_stations)
        if expected_dataset_id and plan["dataset_id"] != expected_dataset_id:
            raise ValueError("Published inputs changed after scheduling. Generate a new training plan.")
        directory = Path(root) / plan["dataset_id"]
        manifest_path = directory / "manifest.json"
        if manifest_path.exists():
            manifest = read_json(manifest_path)
            if all(Path(m["path"]).is_file() and Path(m["path"]).stat().st_size == m["bytes"] for m in manifest["months"]):
                return manifest_path
        directory.mkdir(parents=True, exist_ok=True)
        records = [export_month(client, record, directory, max_stations) for record in plan["months"]]
        write_json(manifest_path, {**plan, "months": records, "status": "ready"})
        return manifest_path
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--latest-month")
    parser.add_argument("--root", default="data/training")
    parser.add_argument("--max-stations", type=int, help="Explicit smoke test only; its models cannot be promoted")
    parser.add_argument("--output", help="Write the dataset manifest path to this small JSON file")
    parser.add_argument("--expected-dataset-id")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    if args.max_stations is not None and args.max_stations < 1:
        parser.error("--max-stations must be positive")
    manifest = build_dataset(args.latest_month, args.root, max_stations=args.max_stations, expected_dataset_id=args.expected_dataset_id)
    if args.output:
        write_json(args.output, {"dataset_manifest": str(manifest.resolve())})
    print(manifest)


if __name__ == "__main__":
    main()
