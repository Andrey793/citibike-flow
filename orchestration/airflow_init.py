"""Initialize writable job folders, metadata and the single heavy-job slot."""

import os
from pathlib import Path
import hashlib
import json
import shutil
import subprocess
import tempfile


def seed_model(bundle="/app/serving_bundle", models="/app/models"):
    """A clean clone can serve before any data collection/training is enabled."""
    bundle,models = Path(bundle),Path(models)
    target = models/"lightgbm_2025"
    if target.exists() or (models/"active.json").exists():
        return
    manifest = json.loads((bundle/"manifest.json").read_text())
    with tempfile.TemporaryDirectory(dir=models,prefix=".packaged-model-") as temporary:
        staged = Path(temporary)/"model"
        shutil.copytree(bundle/"model",staged)
        for path in staged.iterdir():
            if hashlib.sha256(path.read_bytes()).hexdigest() != manifest["checksums"]["model/"+path.name]:
                raise ValueError(f"Packaged model checksum mismatch: {path.name}")
            os.chown(path,1000,1000)
        os.chown(staged,1000,1000)
        staged.rename(target)


def main():
    for name in ("data", "data/jobs", "data/manifests", "data/training", "data/builds",
                 "data/processed", "data/raw", "data/raw/months", "data/raw/extracted",
                 "models", "models/versions"):
        path = Path("/app")/name
        path.mkdir(parents=True,exist_ok=True)
        os.chown(path,1000,1000)
    seed_model()
    subprocess.run(["airflow", "db", "migrate"],check=True)
    subprocess.run(["airflow", "pools", "set", "heavy_jobs", "1",
                    "Only one import, dbt build, export or model fit at a time"],check=True)


if __name__ == "__main__":
    main()
