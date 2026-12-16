"""Discover NYC archives and download/extract complete, versioned months."""

import argparse
import csv
from datetime import datetime, timezone
import logging
import os
from pathlib import Path, PurePosixPath
import re
import shutil
from urllib.parse import quote
import xml.etree.ElementTree as ET
from zipfile import ZipFile

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pipeline.files import checksum, fingerprint, month_start, read_json, write_json

BUCKET = "https://s3.amazonaws.com/tripdata"
REQUIRED = {"ride_id", "start_station_id", "end_station_id", "started_at", "ended_at"}
log = logging.getLogger(__name__)


def session():
    client = requests.Session()
    retry = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])
    client.mount("https://", HTTPAdapter(max_retries=retry))
    client.mount("http://", HTTPAdapter(max_retries=retry))
    return client


def discover_month(month, client=None, bucket=BUCKET):
    """List all matching NYC ZIP objects, including paginated source listings."""
    month_start(month)
    client = client or session()
    params = {"list-type": "2", "prefix": month.replace("-", "")}
    archives = []
    while True:
        response = client.get(bucket, params=params, timeout=(10, 60))
        response.raise_for_status()
        root = ET.fromstring(response.content)
        for item in root.findall("{*}Contents"):
            key = item.findtext("{*}Key")
            if not re.fullmatch(rf"{month.replace('-', '')}-citibike-tripdata(?:[^/]*)\.zip", key or ""):
                continue
            archives.append({"key": key, "size": int(item.findtext("{*}Size")),
                             "etag": item.findtext("{*}ETag"), "last_modified": item.findtext("{*}LastModified")})
        if root.findtext("{*}IsTruncated") != "true":
            break
        params["continuation-token"] = root.findtext("{*}NextContinuationToken")
    return sorted(archives, key=lambda a: a["key"])


def validate_manifest(path, verify_hashes=True):
    manifest = read_json(path)
    if manifest.get("status") != "complete" or not manifest.get("csv_files"):
        raise ValueError(f"Incomplete download manifest: {path}")
    for entry in manifest["archives"] + manifest["csv_files"]:
        target = Path(path).parent / entry["path"]
        if not target.is_file() or target.stat().st_size != entry["size"]:
            raise ValueError(f"Missing or incomplete source file: {target}")
        if verify_hashes and checksum(target) != entry["sha256"]:
            raise ValueError(f"Source checksum changed: {target}")
    return manifest


def csv_entry(path, directory, **details):
    with path.open(newline="",encoding="utf-8-sig") as source:
        reader = csv.reader(source)
        if not REQUIRED.issubset(set(next(reader,[]))) or next(reader,None) is None:
            raise ValueError(f"Invalid or empty trip CSV: {path}")
    return {"path":os.path.relpath(path,directory),"size":path.stat().st_size,
            "sha256":checksum(path),**details}


def extract_zip(path, directory, month, offset=0):
    csv_dir = directory/"csv"; csv_dir.mkdir(parents=True,exist_ok=True)
    entries = []
    with ZipFile(path) as zipped:
        members = [m for m in zipped.infolist() if not m.is_dir() and m.filename.lower().endswith(".csv")
                   and "__MACOSX" not in PurePosixPath(m.filename).parts
                   and not PurePosixPath(m.filename).name.startswith(".")]
        if not members:
            raise ValueError(f"Archive has no trip CSV files: {path}")
        for number,member in enumerate(sorted(members,key=lambda m:m.filename),offset+1):
            output_path = csv_dir/f"{month.replace('-','')}-citibike-tripdata_{number:03d}.csv"
            # Generated names avoid trusting ZIP paths; reading to EOF checks CRC.
            with zipped.open(member) as source,output_path.open("wb") as output:
                shutil.copyfileobj(source,output,length=1024*1024)
            entries.append(csv_entry(output_path,directory,archive=path.name,member=member.filename))
    return entries


def local_month(month, root="data/raw"):
    """Use all supplied parts of a month. CSV-only input must contain every part."""
    root = Path(root)
    prefix = month.replace("-","")
    def belongs(path):
        return path.name.startswith(prefix+"-citibike-tripdata") or any(
            p.name in (month,prefix) or p.name.startswith(prefix+"-citibike-tripdata") for p in path.parents if p != root)
    # Keep user-supplied files in two simple, documented folders.
    supplied = sorted(p for folder in (root/"incoming",root/"extracted") if folder.exists()
                      for p in folder.rglob("*") if p.is_file() and belongs(p))
    csvs = [p for p in supplied if p.suffix.lower() == ".csv"]
    if csvs:
        entries = [csv_entry(p,root) for p in csvs]
        revision = "local_"+fingerprint(entries)[:16]
        directory = root/"months"/month/revision; directory.mkdir(parents=True,exist_ok=True)
        entries = [{**entry,"path":os.path.relpath(path,directory)} for entry,path in zip(entries,csvs)]
        manifest = {"month":month,"revision":revision,"source":"local","status":"complete",
                    "archives":[],"csv_files":entries}
        path = directory/"manifest.json"; write_json(path,manifest)
        return path
    # A complete cached download can be reused even if its ZIP was cleaned up.
    for path in sorted((root/"months"/month).glob("*/manifest.json"),key=lambda p:p.stat().st_mtime_ns,reverse=True):
        manifest = read_json(path)
        if manifest.get("status") != "complete" or not manifest.get("csv_files"):
            continue
        if not all((path.parent/e["path"]).is_file() for e in manifest["csv_files"]):
            continue
        for entry in manifest["csv_files"]:
            target = path.parent/entry["path"]
            if target.stat().st_size != entry["size"] or checksum(target) != entry["sha256"]:
                raise ValueError(f"Cached CSV is damaged: {target}")
        if all((path.parent/e["path"]).is_file() for e in manifest["archives"]):
            validate_manifest(path)
            return path
        # Preserve its original revision, but no longer require absent ZIPs.
        manifest["archives"] = []
        write_json(path,manifest)
        return path
    zips = [p for p in supplied if p.suffix.lower() == ".zip"]
    if not zips:
        return None
    archives = [{"path":os.path.relpath(p,root),"size":p.stat().st_size,"sha256":checksum(p)} for p in zips]
    revision = "local_"+fingerprint(archives)[:16]
    directory = root/"months"/month/revision; directory.mkdir(parents=True,exist_ok=True)
    entries = []
    for path in zips:
        entries.extend(extract_zip(path,directory,month,len(entries)))
    archives = [{**entry,"path":os.path.relpath(path,directory)} for entry,path in zip(archives,zips)]
    manifest_path = directory/"manifest.json"
    write_json(manifest_path,{"month":month,"revision":revision,"source":"local","status":"complete",
                              "archives":archives,"csv_files":entries})
    return manifest_path


def download_month(month, root="data/raw/months", archives=None, bucket=BUCKET, client=None):
    client = client or session()
    archives = archives if archives is not None else discover_month(month, client, bucket)
    if not archives:
        raise FileNotFoundError(f"No NYC archive is published for {month}.")
    revision = fingerprint(archives)[:16]
    directory = Path(root) / month / revision
    manifest_path = directory / "manifest.json"
    if manifest_path.exists():
        existing = read_json(manifest_path)
        if all((directory/e["path"]).is_file() for e in existing.get("archives",[])+existing.get("csv_files",[])):
            validate_manifest(manifest_path)
            log.info("Reusing validated download %s", manifest_path)
            return manifest_path
        manifest_path.unlink()  # Re-extract/re-download missing files on retry.
    directory.mkdir(parents=True, exist_ok=True)
    csv_dir = directory / "csv"
    csv_dir.mkdir(exist_ok=True)
    # A previous interrupted extraction is unpublished; reconstruct it cleanly.
    for path in csv_dir.iterdir():
        path.unlink()
    manifest = {"month": month, "revision": revision, "source": bucket,
                "status": "building", "archives": [], "csv_files": []}
    part = 0
    for archive in archives:
        archive_path = directory / Path(archive["key"]).name
        temporary = archive_path.with_suffix(archive_path.suffix + ".part")
        if not archive_path.is_file() or archive_path.stat().st_size != archive["size"]:
            log.info("Downloading %s", archive["key"])
            with client.get(f"{bucket}/{quote(archive['key'], safe='/')}", stream=True, timeout=(10, 120)) as response:
                response.raise_for_status()
                written = reported = 0
                with temporary.open("wb") as output:
                    for block in response.iter_content(chunk_size=1024 * 1024):
                        output.write(block)
                        written += len(block)
                        if written-reported >= 64*1024*1024:
                            log.info("DOWNLOAD %s %.1f%%",archive["key"],100*written/archive["size"])
                            reported = written
            if temporary.stat().st_size != archive["size"]:
                raise ValueError(f"Incomplete download: {archive['key']}")
            temporary.replace(archive_path)
        manifest["archives"].append({**archive, "path": archive_path.name,
                                     "sha256": checksum(archive_path)})
        entries = extract_zip(archive_path,directory,month,part)
        manifest["csv_files"].extend(entries)
        part += len(entries)
    manifest.update(status="complete", completed_at=datetime.now(timezone.utc).isoformat())
    write_json(manifest_path, manifest)
    log.info("DOWNLOAD READY month=%s parts=%s manifest=%s", month, part, manifest_path)
    return manifest_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True)
    parser.add_argument("--root", default="data/raw/months")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    download_month(args.month, args.root)


if __name__ == "__main__":
    main()
