"""Check saved serving files without importing the training libraries."""

from pathlib import Path
import re

from feature_schema import FEATURE_COLUMNS
from pipeline.files import checksum, read_json


def available_model(root="models"):
    root = Path(root).resolve()
    try:
        pointer = root / "active.json"
        if pointer.exists():
            version = read_json(pointer)["version"]
            if not isinstance(version,str) or not re.fullmatch(r"[A-Za-z0-9_-]+",version):
                return None
            directory = (root/"versions"/version).resolve()
            if directory.parent != root/"versions":
                return None
            state = read_json(directory/"training_manifest.json")
            if state.get("status") != "ready" or state.get("smoke") or not state.get("checksums"):
                return None
            for name,digest in state["checksums"].items():
                if Path(name).name != name or checksum(directory/name) != digest:
                    return None
        else:
            directory = root/"lightgbm_2025"
        for target in ("inflow","outflow"):
            metadata = read_json(directory/f"{target}_metadata.json")
            if metadata.get("feature_columns") != FEATURE_COLUMNS or not metadata.get("station_ids"):
                return None
            with (directory/f"lightgbm_{target}.txt").open("rb") as source:
                if source.readline().strip() != b"tree":
                    return None
        return directory
    except (FileNotFoundError,ValueError,KeyError,TypeError):
        return None
