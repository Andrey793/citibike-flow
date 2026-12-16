"""The same processing steps, separately callable by Airflow or a terminal."""

import argparse
from datetime import datetime, timezone
import logging
from pathlib import Path
from uuid import uuid4

from pipeline.database import availability_path, catalog_database, connect, identifier, initialize, ready_builds
from pipeline.download import validate_manifest
from pipeline.files import fingerprint, read_json, write_json
from pipeline.process import ROOT, create_inputs, import_processed, import_raw, import_routes, month_bounds, run_dbt

log = logging.getLogger(__name__)


def prepare(month, manifest_path, download_manifest=None, processed_dir="data/processed", raw_dir="data/raw/extracted", source="auto"):
    if source not in ("auto","raw","processed"):
        raise ValueError("Source must be auto, raw or processed.")
    start, end = month_bounds(month)
    processed = Path(processed_dir)
    counts = processed / f"{start:%Y%m}_filled.parquet"
    download_revision = None
    if download_manifest:
        source = validate_manifest(download_manifest)
        if source["month"] != month:
            raise ValueError("Download manifest belongs to a different month.")
        raw_dir = str(Path(download_manifest).parent / "csv")
        download_revision = source["revision"] if source.get("source") != "local" else None
        source_kind, inputs = "raw", source
    elif source == "processed" or (source == "auto" and counts.exists() and (processed / f"{start:%Y%m}_routes.parquet").exists()):
        source_kind = "processed"
        paths = [counts, *sorted(processed.glob("??????_routes.parquet"))]
        inputs = [(str(p), p.stat().st_size, p.stat().st_mtime_ns) for p in paths if p == counts or p.name[:6] <= start.strftime("%Y%m")]
    else:
        source_kind = "raw"
        paths = sorted(Path(raw_dir).glob(f"{start:%Y%m}-citibike-tripdata*.csv"))
        inputs = [(str(p), p.stat().st_size, p.stat().st_mtime_ns) for p in paths]
    sql_version = fingerprint({str(p.relative_to(ROOT)): p.read_text()
                               for p in sorted((ROOT / "processing/dbt").rglob("*")) if p.suffix in (".sql", ".yml")})
    client = connect()
    try:
        initialize(client)
        # Cleanup may already have removed the source files. Reusing the tested
        # published result must not create an empty replacement build.
        missing_source = not download_manifest and ((source_kind == "processed" and not counts.exists()) or
                                                    (source_kind == "raw" and not paths))
        if source != "raw" and missing_source:
            rows = client.query(f"""
                SELECT r.build_database,s.source_fingerprint,s.source_kind
                FROM {catalog_database()}.ready_history r
                INNER JOIN {catalog_database()}.history_sources s USING build_database
                WHERE r.history_month={{month:Date}} AND r.feature_schema=1
                ORDER BY r.ready_at DESC,r.build_database DESC LIMIT 1
            """,parameters={"month":start.date()}).result_rows
            if rows:
                database,source_id,source_kind = rows[0]
                manifest = {"month":month,"database":database,"source_fingerprint":source_id,
                            "source_kind":source_kind,"status":"ready"}
                write_json(manifest_path,manifest)
                return manifest
        dependencies = [(str(b["month"]),b["database"]) for b in ready_builds(client) if b["month"] < start.date()]
        route_files = [(str(p),p.stat().st_size,p.stat().st_mtime_ns)
                       for p in sorted(processed.glob("??????_routes.parquet")) if p.name[:6] < start.strftime("%Y%m")]
        source_id = fingerprint({"month":month,"kind":source_kind,"inputs":inputs,"sql":sql_version,
                                 "earlier_builds":dependencies,"earlier_route_files":route_files})
        existing = client.query(f"""
            SELECT s.build_database FROM {catalog_database()}.history_sources s
            INNER JOIN {catalog_database()}.ready_history r USING build_database
            WHERE source_fingerprint = {{source:String}} LIMIT 1
        """, parameters={"source": source_id}).result_rows
        if existing:
            manifest = {"month": month, "database": existing[0][0], "source_fingerprint": source_id,
                        "download_revision": download_revision, "status": "ready"}
            write_json(manifest_path, manifest)
            return manifest
        if Path(manifest_path).exists():
            previous = read_json(manifest_path)
            old_database = identifier(previous["database"])
            tables = {r[0] for r in client.query("SELECT name FROM system.tables WHERE database={db:String}",parameters={"db":old_database}).result_rows}
            required = {"input_flows","input_trips","input_routes"} if previous.get("status") == "imported" else {
                "station_flows","station_activity","serving_activity","weekday_profiles","network_activity","archive_routes"}
            if (previous.get("source_fingerprint") == source_id and previous.get("status") in ("imported","tested") and required <= tables):
                return previous
            # A ready build is reused only through the live catalog above.
            # Discard this month's abandoned import before retrying it.
            registered = client.query(f"SELECT count() FROM {catalog_database()}.ready_history WHERE build_database={{db:String}}",parameters={"db":old_database}).first_row[0]
            if not registered and old_database.startswith("bike_build_"):
                client.command(f"DROP DATABASE IF EXISTS {old_database} SYNC")
        # A retry starts a fresh unpublished DB, never appends to half an import.
        database = f"bike_build_{uuid4().hex}"
        manifest = {"month": month, "database": database, "source_fingerprint": source_id,
                    "source_kind": source_kind, "download_revision":download_revision,
                    "earlier_builds":dependencies, "status": "importing"}
        write_json(manifest_path, manifest)
        create_inputs(client, database)
        log.info("IMPORT month=%s source=%s database=%s",month,source_kind,database)
        if source_kind == "processed":
            import_processed(client, database, counts, start, end)
        else:
            files = [Path(download_manifest).parent/e["path"] for e in source["csv_files"]] if download_manifest else None
            import_raw(client, database, Path(raw_dir), start, paths=files)
        import_routes(client, database, processed, start, end, include_current=source_kind == "processed")
        manifest["status"] = "imported"
        write_json(manifest_path, manifest)
        return manifest
    finally:
        client.close()


def transform(manifest_path):
    manifest = read_json(manifest_path)
    if manifest["status"] in ("tested", "ready"):
        return manifest
    if manifest["status"] != "imported":
        raise ValueError("Import must finish before dbt runs.")
    run_dbt(identifier(manifest["database"]), manifest["month"], manifest["source_kind"],
            Path(manifest_path).resolve().parent / "dbt")
    manifest["status"] = "tested"
    write_json(manifest_path, manifest)
    return manifest


def publish(manifest_path):
    manifest = read_json(manifest_path)
    if manifest["status"] not in ("tested", "ready"):
        raise ValueError("dbt build/tests must pass before publication.")
    client = connect()
    try:
        initialize(client)
        exists = client.query(f"SELECT count() FROM {catalog_database()}.ready_history WHERE build_database = {{build:String}}",
                              parameters={"build": identifier(manifest["database"])}).first_row[0]
        if not exists:
            ready_at = datetime.now(timezone.utc)
            client.insert(f"{catalog_database()}.history_sources", [[manifest["database"], manifest["source_fingerprint"], manifest["source_kind"]]],
                          column_names=["build_database", "source_fingerprint", "source_kind"])
            client.insert(f"{catalog_database()}.ready_history", [[month_bounds(manifest["month"])[0].date(),
                          manifest["database"], ready_at, 1]],
                          column_names=["history_month", "build_database", "ready_at", "feature_schema"])
        # Observed availability starts when serving first has usable history,
        # not when a downloader first checks an empty source. Keep test and
        # serving catalogs' clocks separate.
        if not availability_path().exists():
            earliest = client.query(f"SELECT min(ready_at) FROM {catalog_database()}.ready_history").first_row[0]
            write_json(availability_path(),{"started_at":earliest.isoformat(),"catalog":catalog_database()})
        if manifest.get("download_revision"):
            write_json(Path("data/manifests")/catalog_database()/f"{manifest['month']}_archive_ready.json",
                       {"revision":manifest["download_revision"],"database":manifest["database"]})
        manifest["status"] = "ready"
        write_json(manifest_path, manifest)
        log.info("READY month=%s database=%s", manifest["month"], manifest["database"])
        return manifest
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["prepare", "transform", "publish"])
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--month")
    parser.add_argument("--download-manifest")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    if args.stage == "prepare":
        if not args.month:
            parser.error("prepare requires --month")
        prepare(args.month, args.manifest, args.download_manifest)
    elif args.stage == "transform":
        transform(args.manifest)
    else:
        publish(args.manifest)


if __name__ == "__main__":
    main()
