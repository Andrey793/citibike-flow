"""Inspect history, then repair or update it one month at a time."""

import argparse
from datetime import datetime
import json
import logging
from pathlib import Path
from zoneinfo import ZoneInfo

from feature_schema import ACTIVITY_DTYPES, AVERAGE_COLUMNS
from pipeline.cleanup import STAGING_TABLES
from pipeline.database import catalog_database, connect, identifier, initialize, ready_builds
from pipeline.download import discover_month, download_month, local_month
from pipeline.files import fingerprint, month_start, read_json, shift_month, write_json
from pipeline.stages import prepare, transform, publish

log = logging.getLogger(__name__)
FEATURE_TABLES = {
    "serving_activity":{"station_id",*(set(ACTIVITY_DTYPES)-{"network_outflow_prev_month"})},
    "weekday_profiles":{"station_id","weekday","slot",*AVERAGE_COLUMNS},
    "network_activity":{"network_outflow_prev_month"},
    "archive_routes":{"day","start_station_id","end_station_id","rides"},
}
LABEL_TABLES = {"station_flows":{"station_id","bin","inflow","outflow"},
                "station_activity":{"station_id"}}


def inventory(client, builds):
    """Check real tables/columns and profile coverage, not just ready markers."""
    databases = sorted({identifier(b["database"]) for b in builds})
    if not databases:
        return {}
    columns = {}
    for db,table,name in client.query("SELECT database,table,name FROM system.columns WHERE database IN {dbs:Array(String)}",
                                     parameters={"dbs":databases}).result_rows:
        columns.setdefault(db,{}).setdefault(table,set()).add(name)
    result = {}
    for db in databases:
        tables = columns.get(db,{})
        features = all(names <= tables.get(table,set()) for table,names in FEATURE_TABLES.items())
        labels = all(names <= tables.get(table,set()) for table,names in LABEL_TABLES.items())
        if features:
            stations = client.query(f"SELECT count() FROM {db}.serving_activity").first_row[0]
            profiles = client.query(f"SELECT count() FROM {db}.weekday_profiles").first_row[0]
            network = client.query(f"SELECT count() FROM {db}.network_activity").first_row[0]
            features = stations > 0 and profiles == stations*2016 and network == 1
        if labels:
            labels = client.query(f"SELECT count() FROM {db}.station_flows").first_row[0] > 0
        result[db] = {"features":features,"labels":labels}
    return result


def window_months(latest):
    return [shift_month(latest,i) for i in range(-12,1)]


def usable_window(builds, health, months):
    ready,invalid = {},[]
    for build in builds:
        month = build["month"].strftime("%Y-%m")
        if month not in months:
            continue
        valid = health[build["database"]]
        if valid["features"] and (month == months[0] or valid["labels"]):
            ready[month] = build["database"]
        else:
            invalid.append(build["database"])
    return ready,invalid


def inspect_history(output, latest_month=None, root="."):
    root = Path(root).resolve()
    current = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m")
    if latest_month:
        month_start(latest_month)
        if latest_month >= current:
            raise ValueError("History must end in a completed month.")
    client = connect()
    try:
        initialize(client)
        builds = ready_builds(client)
        health = inventory(client,builds)
        archives,refresh = {},[]
        if latest_month is None:
            # A network/database outage raises normally; it is not an empty install.
            for offset in range(1,4):
                month = shift_month(current,-offset)
                found = discover_month(month)
                if found:
                    archives[month] = found
                    marker = root/"data/manifests"/catalog_database()/f"{month}_archive_ready.json"
                    if marker.exists() and read_json(marker)["revision"] != fingerprint(found)[:16]:
                        refresh.append(month)
            if not archives:
                raise FileNotFoundError("No recent complete NYC archive was published; set latest_month explicitly.")
            latest_month = max(archives)
        required = window_months(latest_month)
        usable,invalid = usable_window(builds,health,required)
        # A healthy previous rolling year means a missing newly released month
        # is a normal update. Holes/lost tables in that year select repair.
        previous = max((b["month"].strftime("%Y-%m") for b in builds if b["month"].strftime("%Y-%m") <= latest_month),default=None)
        base_ok = False
        if previous:
            base = window_months(previous)
            available = {b["month"].strftime("%Y-%m") for b in builds
                         if health[b["database"]]["features"] and
                         (b["month"].strftime("%Y-%m") == base[0] or health[b["database"]]["labels"])}
            base_ok = set(base) <= available
        plan = {"latest_month":latest_month,"months":required,"ready":usable,
                "missing":[m for m in required if m not in usable],"invalid_builds":invalid,
                "refresh":[m for m in refresh if m in required],"archives":archives,
                "branch":"update_months" if base_ok and not invalid else "repair_history"}
        write_json(output,plan)
        return plan
    finally:
        client.close()


def remove_raw(manifest_path, raw_root):
    """Only a published replacement permits deleting this month's raw inputs."""
    raw_root = Path(raw_root).resolve()
    path = Path(manifest_path)
    manifest = read_json(path)
    for entry in manifest["archives"]+manifest["csv_files"]:
        target = (path.parent/entry["path"]).resolve()
        if target.is_relative_to(raw_root):
            target.unlink(missing_ok=True)
    path.unlink(missing_ok=True)


def prepare_history(plan_path, root="."):
    root = Path(root).resolve()
    plan = read_json(plan_path)
    client = connect()
    try:
        initialize(client)
        # A retry checks the database again, including publication that may have
        # finished just before an interrupted checkpoint write.
        builds = ready_builds(client)
        plan["ready"],invalid = usable_window(builds,inventory(client,builds),plan["months"])
        plan["invalid_builds"] = sorted(set(plan["invalid_builds"]+invalid))
        refresh = []
        for month in plan["refresh"]:
            marker = root/"data/manifests"/catalog_database()/f"{month}_archive_ready.json"
            if not marker.exists() or read_json(marker)["revision"] != fingerprint(plan["archives"][month])[:16]:
                refresh.append(month)
        plan["refresh"] = refresh
        # Stop selecting broken published versions before rebuilding them.
        for db in plan["invalid_builds"]:
            db = identifier(db)
            for table in ("ready_history","history_sources"):
                client.command(f"ALTER TABLE {catalog_database()}.{table} DELETE WHERE build_database={{db:String}} SETTINGS mutations_sync=1",parameters={"db":db})
        processed,raw = root/"data/processed",root/"data/raw"
        for index,month in enumerate(plan["months"],1):
            if month in plan["ready"] and month not in plan["refresh"]:
                log.info("HISTORY %s/13 month=%s already ready",index,month)
                continue
            log.info("HISTORY %s/13 month=%s: locate input, import, dbt, publish",index,month)
            prefix = month.replace("-","")
            paired = all((processed/f"{prefix}_{kind}.parquet").is_file() for kind in ("filled","routes"))
            source = None
            if month in plan["refresh"]:
                source = download_month(month,raw/"months",archives=plan["archives"][month])
            elif not paired:
                source = local_month(month,raw) or download_month(month,raw/"months",archives=plan["archives"].get(month))
            manifest = root/"data/builds"/catalog_database()/"history"/month/"build.json"
            prepare(month,manifest,source,processed_dir=processed,raw_dir=raw/"extracted")
            transform(manifest)
            publish(manifest)
            database = read_json(manifest)["database"]
            # All serving/label tables are materialized. Keep only the outputs
            # instead of accumulating thirteen months of raw staging tables.
            for table in sorted(STAGING_TABLES):
                client.command(f"DROP TABLE IF EXISTS {identifier(database)}.{table} SYNC")
            if source:
                remove_raw(source,raw)
            # Save each completed month so an Airflow retry resumes here.
            plan["ready"][month] = database
            plan["missing"] = [m for m in plan["missing"] if m != month]
            plan["refresh"] = [m for m in plan["refresh"] if m != month]
            write_json(plan_path,plan)
        # The replacement is published; its damaged predecessor can now go.
        for db in plan["invalid_builds"]:
            if db.startswith("bike_build_"):
                client.command(f"DROP DATABASE IF EXISTS {identifier(db)} SYNC")
        return plan
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage",choices=["inspect","prepare"])
    parser.add_argument("--plan",required=True)
    parser.add_argument("--latest-month")
    parser.add_argument("--root",default=".")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    result = inspect_history(args.plan,args.latest_month,args.root) if args.stage == "inspect" else prepare_history(args.plan,args.root)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
