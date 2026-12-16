"""Read the packaged historical features without a database or data updates."""

from datetime import date
from functools import lru_cache
from pathlib import Path

import pyarrow.dataset as ds
import pyarrow.parquet as pq

from feature_schema import FEATURE_COLUMNS
from inference.predictor import Predictor
from pipeline.files import checksum, read_json


class FrozenFeatureStore:
    def __init__(self, directory, manifest):
        directory = Path(directory)
        self.month = date.fromisoformat(manifest["history_month"]+"-01")
        self.build = manifest["feature_build"]
        self.network = manifest["network_outflow_prev_month"]
        self.summary = pq.read_table(directory/"features/activity.parquet").to_pandas().set_index("station_id")
        self.profiles = ds.dataset(directory/"features/profiles.parquet",format="parquet")
        if not self.summary.index.is_unique or self.summary.empty:
            raise ValueError("Packaged station activity is empty or contains duplicate stations.")
        if self.profiles.count_rows() != len(self.summary)*2016:
            raise ValueError("Packaged weekday/time profiles are incomplete.")

    @lru_cache(maxsize=256)
    def station_profiles(self, station):
        # Parquet statistics skip unrelated station row groups. Cache only the
        # requested stations instead of loading the whole profile table in RAM.
        frame = self.profiles.to_table(filter=ds.field("station_id")==station).to_pandas()
        return frame.set_index(["weekday","slot"])

    def fetch(self, station_id, forecast_start):
        if self.month >= forecast_start.date().replace(day=1):
            raise ValueError("The packaged history must precede the forecast month.")
        historical = self.summary.loc[station_id].to_dict() if station_id in self.summary.index else {}
        historical["network_outflow_prev_month"] = self.network
        profiles = self.station_profiles(station_id)
        if not profiles.empty:
            slot = forecast_start.hour*12+forecast_start.minute//5
            historical.update(profiles.loc[(forecast_start.weekday(),slot)].drop("station_id").to_dict())
        return historical,self.month,self.build


def bundle_manifest(directory):
    directory = Path(directory)
    manifest = read_json(directory/"manifest.json")
    if manifest.get("feature_columns") != FEATURE_COLUMNS or manifest.get("format_version") != 1:
        raise ValueError("Serving bundle has an incompatible feature schema.")
    expected = {"model/lightgbm_inflow.txt","model/lightgbm_outflow.txt",
                "model/inflow_metadata.json","model/outflow_metadata.json",
                "features/activity.parquet","features/profiles.parquet"}
    if set(manifest["checksums"]) != expected:
        raise ValueError("Serving bundle is incomplete.")
    for name,digest in manifest["checksums"].items():
        if checksum(directory/name) != digest:
            raise ValueError(f"Serving bundle checksum mismatch: {name}")
    return manifest


def load_bundle(directory):
    directory = Path(directory)
    manifest = bundle_manifest(directory)
    predictor = Predictor(directory/"model",FrozenFeatureStore(directory,manifest))
    predictor.model_version = manifest["model_version"]
    return predictor
