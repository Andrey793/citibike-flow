"""Short job commands used by the DAGs; print only small JSON references last."""

import argparse
from datetime import datetime
import json
import logging
from pathlib import Path
import sys
from uuid import uuid4
from zoneinfo import ZoneInfo

from pipeline.database import availability_path, catalog_database, connect, initialize, ready_builds
from pipeline.download import discover_month, download_month
from pipeline.files import checksum, fingerprint, month_start, read_json, shift_month, write_json
from pipeline.models import available_model


def discover(month, output):
    current = datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m")
    automatic = month in (None,"latest")
    if not automatic:
        month_start(month)
        if month >= current:
            raise ValueError("Only completed historical months can be downloaded.")
    client = connect()
    try:
        initialize(client)
        ready = {b["month"].strftime("%Y-%m") for b in ready_builds(client)}
    finally:
        client.close()
    candidates = [shift_month(current,-i) for i in range(1,4)] if automatic else [month]
    for candidate in candidates:
        archives = discover_month(candidate)
        if not archives:
            continue
        revision = fingerprint(archives)[:16]
        existing = Path("data/raw/months")/candidate
        # Check recent delayed publications, without automatically backfilling
        # a whole year. Revisions are detectable for archives downloaded here.
        published = Path("data/manifests")/catalog_database()/f"{candidate}_archive_ready.json"
        published_revision = read_json(published)["revision"] if published.exists() else None
        # A complete download is not a successful publication: keep retrying
        # a revision whose import/dbt/publication failed in an earlier run.
        changed = published_revision != revision and (published.exists() or (existing/revision/"manifest.json").exists())
        if automatic and candidate in ready and not changed:
            continue
        write_json(output,{"month":candidate,"archives":archives})
        print(json.dumps({"source_plan":output,"month":candidate}))
        return 0
    print("No newly published historical archive; normal skip.")
    return 99


def download(plan_path, output):
    plan = read_json(plan_path)
    manifest = download_month(plan["month"],archives=plan["archives"])
    write_json(output,{"download_manifest":str(manifest.resolve())})


def training_id(dataset_id):
    code = Path(__file__).resolve().parents[1]/"training"
    return fingerprint({"dataset":dataset_id,"trainer":checksum(code/"train.py"),
                        "input":checksum(code/"input.py"),"promotion":checksum(code/"promote.py")})[:20]


def completion_path(plan_id):
    return Path("data/manifests")/catalog_database()/"training"/f"{plan_id}.json"


def record_training(model_reference):
    bundle = Path(read_json(model_reference)["bundle"])
    state = read_json(bundle/"training_manifest.json")
    if state["smoke"]:
        return
    report = read_json(bundle/"promotion_report.json")
    if report["decision"] not in ("promoted","already_active","rejected"):
        raise ValueError("Training has no completed promotion decision.")
    write_json(completion_path(training_id(state["dataset_id"])),{
        "dataset_id":state["dataset_id"],"version":state["version"],"decision":report["decision"]})


def training_plan(output, latest_month=None, request_id=None, smoke=False):
    from pipeline.datasets import plan_window
    client = connect()
    try:
        initialize(client)
        tracking = availability_path()
        started = read_json(tracking)["started_at"] if tracking.exists() else None
        try:
            plan = plan_window(ready_builds(client),latest_month,started,max_stations=2 if smoke else None)
        except ValueError as error:
            print(f"Training skipped: {error}")
            return 99
        plan_id = training_id(plan["dataset_id"])
        if not smoke and completion_path(plan_id).exists() and available_model():
            print("Training already completed for these inputs; serving model files are available.")
            return 99
        # A new update run can retry a failed fit or recover deleted model files.
        # Task retries within the same update use the same request ID.
        run_id = "rolling_"+plan_id+"_"+fingerprint(request_id or uuid4().hex)[:12]
        result = {"latest_month":plan["validation_month"],"dataset_id":plan["dataset_id"],"run_id":run_id,"smoke":smoke}
        write_json(output,result)
        print(json.dumps(result))
        return 0
    finally:
        client.close()


def backfill(start, end):
    """Explicit bootstrap/backfill, sequentially; no surprise year-long downloads."""
    from pipeline.stages import prepare, transform, publish
    client = connect()
    try:
        initialize(client)
        published = {b["month"].strftime("%Y-%m") for b in ready_builds(client)}
    finally:
        client.close()
    month = start
    while month <= end:
        if month in published:
            print(f"Reusing ready month {month}")
            month = shift_month(month,1)
            continue
        local = Path("data/processed") / f"{month.replace('-','')}_filled.parquet"
        route = local.with_name(f"{month.replace('-','')}_routes.parquet")
        source = None if local.exists() and route.exists() else download_month(month)
        manifest = Path("data/builds/manual") / month / "build.json"
        prepare(month,manifest,source)
        transform(manifest)
        publish(manifest)
        month = shift_month(month,1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command",required=True)
    p = sub.add_parser("discover"); p.add_argument("--month",required=True); p.add_argument("--output",required=True)
    p = sub.add_parser("download"); p.add_argument("--plan",required=True); p.add_argument("--output",required=True)
    p = sub.add_parser("prepare"); p.add_argument("--month"); p.add_argument("--download-reference",required=True); p.add_argument("--manifest",required=True)
    p = sub.add_parser("training-plan"); p.add_argument("--output",required=True); p.add_argument("--latest-month")
    p.add_argument("--history-plan"); p.add_argument("--request-id"); p.add_argument("--smoke",action="store_true")
    p = sub.add_parser("record-training"); p.add_argument("--model-reference",required=True)
    p = sub.add_parser("backfill"); p.add_argument("--start",required=True); p.add_argument("--end",required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    if args.command == "discover":
        sys.exit(discover(args.month,args.output))
    elif args.command == "download":
        download(args.plan,args.output)
    elif args.command == "prepare":
        from pipeline.stages import prepare
        source = read_json(args.download_reference)["download_manifest"]
        month = args.month or read_json(source)["month"]
        prepare(month,args.manifest,source)
    elif args.command == "training-plan":
        latest = read_json(args.history_plan)["latest_month"] if args.history_plan else args.latest_month
        sys.exit(training_plan(args.output,latest,args.request_id,args.smoke))
    elif args.command == "record-training":
        record_training(args.model_reference)
    else:
        month_start(args.start); month_start(args.end)
        if args.start > args.end:
            parser.error("--start must precede --end")
        backfill(args.start,args.end)


if __name__ == "__main__":
    main()
