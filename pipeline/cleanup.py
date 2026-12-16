"""Keep the rolling year and its dependencies. Print a plan before deleting.

Run without --apply to inspect the plan. Airflow runs this after publication,
under the same single-slot pool as processing and training.
"""

import argparse
from datetime import datetime
import json
from pathlib import Path
import re
import shutil

import pyarrow.parquet as pq

from pipeline.database import availability_path, catalog_database, connect, identifier, ready_builds
from pipeline.datasets import history_segments
from pipeline.files import read_json, shift_month, write_json

FEATURE_TABLES = {"serving_activity", "weekday_profiles", "network_activity", "archive_routes"}
STAGING_TABLES = {"input_trips", "input_flows", "input_routes", "stg_trips"}


def model_keep_set(root):
    root = Path(root)
    pointer = root / "active.json"
    active = root / "lightgbm_2025"
    if pointer.exists():
        version = read_json(pointer)["version"]
        if not re.fullmatch(r"[A-Za-z0-9_-]+", version):
            raise ValueError("Invalid active model pointer; cleanup stopped.")
        active = root / "versions" / version
    if pointer.exists() and not active.is_dir():
        raise ValueError("Active model folder is missing; cleanup stopped.")
    keep = {active.resolve()} if active.is_dir() else set()
    candidates = []
    for path in (root / "versions").glob("*/training_manifest.json"):
        state = read_json(path)
        if state.get("status") == "training":
            raise ValueError("A model is training. Run cleanup after it finishes.")
        report = path.parent / "promotion_report.json"
        rejected = report.exists() and read_json(report).get("decision") == "rejected"
        if state.get("status") == "ready" and not state.get("smoke") and not rejected:
            candidates.append(path)
    if candidates:
        newest = max(candidates, key=lambda p:p.stat().st_mtime_ns)
        active_manifest = active / "training_manifest.json"
        if not active_manifest.exists() or newest.stat().st_mtime_ns > active_manifest.stat().st_mtime_ns:
            keep.add(newest.parent.resolve())  # Candidate awaiting comparison.
    return keep


def unused_models(root):
    root = Path(root)
    keep = model_keep_set(root)
    folders = [p for p in (root / "versions").glob("*") if p.is_dir()]
    folders += [p for p in root.glob("lightgbm_*") if p.is_dir()]
    return [p for p in folders if not p.is_symlink() and p.resolve() not in keep]


def prune_models(root="models", artifacts_dir=None, apply=False):
    root = Path(root)
    keep = model_keep_set(root)
    removals = unused_models(root)
    # MLflow has no general delete-artifact API. Its local artifact volume is
    # mounted only into cleanup-capable containers. Preserve lightweight metrics.
    manifests = Path(artifacts_dir).glob("**/model_bundle/training_manifest.json") if artifacts_dir else []
    for manifest in manifests:
        state = read_json(manifest)
        if state.get("version") not in {p.name for p in keep}:
            removals.extend(manifest.parent.glob("**/lightgbm_*.txt"))
    if apply:
        for path in removals:
            if path.is_symlink():
                continue
            shutil.rmtree(path) if path.is_dir() else path.unlink(missing_ok=True)
    return [str(p) for p in removals]


def prepared_months(root):
    """Count/route Parquet pairs replace the information we need from raw trips."""
    months = set()
    for counts in Path(root).glob("??????_filled.parquet"):
        routes = counts.with_name(counts.name.replace("_filled", "_routes"))
        if not routes.exists():
            continue
        count_file, route_file = pq.ParquetFile(counts), pq.ParquetFile(routes)
        if (count_file.metadata.num_rows and
            {"station_id","inflow","outflow","year","month","date","hour","minute"} <= set(count_file.schema.names) and
            {"day","start_station_id","end_station_id","rides"} <= set(route_file.schema.names)):
            months.add(counts.name[:4]+"-"+counts.name[4:6])
    return months


def retention_plan(root, builds, latest_month=None, artifacts_dir=None):
    root = Path(root).resolve()
    prepared = prepared_months(root / "data/processed")
    available = prepared | {b["month"].strftime("%Y-%m") for b in builds}
    if not available:
        raise ValueError("No complete prepared month; cleanup cannot choose a safe window.")
    latest = latest_month or max(available)
    if latest not in available:
        raise ValueError("The retention anchor has no prepared data.")
    if latest != max(available):
        raise ValueError("Cleanup must use the newest prepared month; older anchors could discard newer data.")
    first = shift_month(latest, -11)
    windows = [shift_month(first,i) for i in range(12)]
    newest = {}
    for build in sorted(builds,key=lambda b:(b["ready_at"],b["database"])):
        newest[build["month"].strftime("%Y-%m")] = build["database"]
    labels = {newest[m] for m in windows if m in newest}
    tracking_file = root / availability_path()
    tracking = read_json(tracking_file)["started_at"] if tracking_file.exists() else None
    features = set()
    for month in windows:
        features.update(s["history_database"] for s in history_segments(month,builds,tracking) if s["history_database"])
    # Serving must keep its latest usable source, even during an incomplete backfill.
    if builds:
        features.add(newest[max(newest)])
    keep_databases = labels | features
    files = []
    # Keep one preceding count/route month until a ready DB can supply its features.
    previous = shift_month(first,-1)
    # Once every retained month is published, old route files are needed only
    # for ride endings in the next month. During bootstrap keep enough to build gaps.
    missing = [m for m in [previous,*windows] if m not in newest]
    route_from = (min(missing) if missing else shift_month(latest,1))+"-01"
    for path in (root / "data/processed").glob("*"):
        match = re.match(r"(\d{4})(\d{2})_(.+)",path.name)
        if not match or not path.is_file():
            continue
        month = match[1]+"-"+match[2]
        kind = match[3]
        if kind in ("features.parquet","neighbors.parquet","filled.csv") and (month in prepared or month in newest or month < previous):
            files.append(path)  # Legacy caches; the service exports from dbt.
        elif kind == "filled.parquet" and (month in newest or month < previous):
            files.append(path)
        elif kind == "routes.parquet":
            if month >= previous and month not in newest:
                continue  # Even an empty route file is needed to bootstrap this month.
            parquet = pq.ParquetFile(path)
            last_days = [parquet.metadata.row_group(i).column(parquet.schema.names.index("day")).statistics
                         for i in range(parquet.metadata.num_row_groups)]
            if any(s is None or s.max is None or str(s.max)[:10] >= route_from for s in last_days):
                continue
            files.append(path)
    ready_months = {b["month"].strftime("%Y-%m") for b in builds}
    # A retained raw month is removable only with a complete prepared replacement.
    for directory in [root / "data/raw", root]:
        paths = directory.rglob("*") if directory.name == "raw" else directory.glob("*-citibike-tripdata*")
        for path in paths:
            if not path.is_file() or path.suffix.lower() not in (".zip",".csv"):
                continue
            match = re.match(r"(\d{4})(\d{2})",path.name)
            if match:
                month = match[1]+"-"+match[2]
            else:
                match = next((p.name for p in path.parents if re.fullmatch(r"\d{4}-\d{2}",p.name)),None)
                if not match:
                    continue
                month = match
            if month in prepared or month in ready_months or month < previous:
                files.append(path)
    datasets = list((root / "data/training").glob("*/manifest.json"))
    usable = [p for p in datasets if not read_json(p).get("smoke") and
              [m["month"] for m in read_json(p).get("months",[])] == windows]
    keep_dataset = max(usable,key=lambda p:p.stat().st_mtime_ns).parent if usable else None
    files += [p.parent for p in datasets if p.parent != keep_dataset]
    files += [p for p in (root/"data/training").glob("*") if p.is_dir() and
              re.fullmatch(r"[a-f0-9]{20}",p.name) and not (p/"manifest.json").exists()]
    model_removals = [Path(p) for p in prune_models(root/"models", artifacts_dir)]
    files += [p for p in model_removals if p.resolve().is_relative_to(root)]
    artifact_files = [str(p) for p in model_removals if not p.resolve().is_relative_to(root)]
    files = sorted({p for p in files if not p.is_symlink() and p.resolve().is_relative_to(root)})
    return {"first_month":first,"latest_month":latest,"route_from":route_from,"files":[str(p) for p in files],"artifact_files":artifact_files,
            "keep_label_databases":sorted(labels),"keep_feature_databases":sorted(features),
            "drop_databases":sorted({b["database"] for b in builds}-keep_databases),
            "bytes":sum(sum(f.stat().st_size for f in p.rglob('*') if f.is_file()) if p.is_dir() else p.stat().st_size for p in files)}


def cleanup(root=".", latest_month=None, apply=False, files_only=False, artifacts_dir=None):
    root = Path(root).resolve()
    client = None if files_only else connect()
    try:
        builds = ready_builds(client) if client is not None else []
        plan = retention_plan(root, builds, latest_month, None if files_only else artifacts_dir)
        plan["keep_route_databases"] = []
        if client is not None:
            # A ride can end after its source archive's month. Keep only the
            # small needed route tail if an otherwise expired DB contains it.
            route_cutoff = plan["route_from"]
            for database in list(plan["drop_databases"]):
                database = identifier(database)
                exists = client.query(f"EXISTS TABLE {database}.archive_routes").first_row[0]
                if exists:
                    last_day = client.query(f"SELECT max(day) FROM {database}.archive_routes").first_row[0]
                    if str(last_day) >= route_cutoff:
                        plan["keep_route_databases"].append(database)
                        plan["drop_databases"].remove(database)
        if apply:
            # Do not race unfinished download/import/export work.
            if list((root/"data/raw").rglob("*.part")) or list((root/"data/training").rglob("*.part")):
                raise ValueError("An unfinished download/export exists; resolve it before cleanup.")
            for path in [*(root/"data/jobs").glob("**/build.json"),*(root/"data/builds").glob("**/build.json")]:
                if read_json(path).get("status") in ("importing","imported","tested"):
                    raise ValueError(f"An unpublished build still needs its inputs: {path}")
            if client is not None:
                for database in plan["drop_databases"]:
                    database = identifier(database)
                    client.command(f"ALTER TABLE {catalog_database()}.ready_history DELETE WHERE build_database={{build:String}} SETTINGS mutations_sync=1",parameters={"build":database})
                    client.command(f"ALTER TABLE {catalog_database()}.history_sources DELETE WHERE build_database={{build:String}} SETTINGS mutations_sync=1",parameters={"build":database})
                    client.command(f"DROP DATABASE {database} SYNC")
                retained = set(plan["keep_label_databases"]) | set(plan["keep_feature_databases"]) | set(plan["keep_route_databases"])
                for database in retained:
                    tables = client.query("SELECT name FROM system.tables WHERE database={db:String}",parameters={"db":database}).result_rows
                    for (table,) in tables:
                        keep = {"archive_routes"} if database in plan["keep_route_databases"] else FEATURE_TABLES
                        if table in STAGING_TABLES or (database not in plan["keep_label_databases"] and table not in keep):
                            client.command(f"DROP TABLE {identifier(database)}.{identifier(table)} SYNC")
                    if database not in plan["keep_label_databases"] and ("archive_routes",) in tables:
                        client.command(f"ALTER TABLE {identifier(database)}.archive_routes DELETE WHERE day < {{cutoff:Date}} SETTINGS mutations_sync=1",parameters={"cutoff":route_cutoff})
            for name in plan["files"]:
                path = Path(name)
                shutil.rmtree(path) if path.is_dir() else path.unlink(missing_ok=True)
            for name in plan["artifact_files"]:
                path = Path(name)
                if not path.is_symlink():
                    path.unlink(missing_ok=True)
            # A purged download must be downloadable again, not a broken "complete" cache.
            for path in (root/"data/raw/months").glob("*/*/manifest.json"):
                info = read_json(path)
                if any(not (path.parent/entry["path"]).exists() for entry in info.get("archives",[])+info.get("csv_files",[])):
                    path.unlink()
            for path in sorted((root/"data/raw").rglob('*'),key=lambda p:len(p.parts),reverse=True):
                if path.is_dir() and not path.is_symlink():
                    try:
                        path.rmdir()  # Removes empty folders only.
                    except OSError:
                        pass
            write_json(root/"data/manifests/last_cleanup.json",plan)
        return plan
    finally:
        if client is not None:
            client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply",action="store_true")
    parser.add_argument("--files-only",action="store_true",help="Leave ClickHouse untouched; useful while Docker is stopped")
    parser.add_argument("--latest-month")
    parser.add_argument("--artifacts-dir",default="/mlartifacts")
    args = parser.parse_args()
    if args.apply and catalog_database().endswith("_test") and not args.files_only:
        parser.error("Use an isolated temporary root for cleanup tests; do not prune project files from a test DAG.")
    print(json.dumps(cleanup(latest_month=args.latest_month,apply=args.apply,files_only=args.files_only,
                             artifacts_dir=args.artifacts_dir),indent=2))


if __name__ == "__main__":
    main()
