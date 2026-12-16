"""Pure prediction path: saved encoding + ready history + two fixed models."""

from collections import OrderedDict
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
from zoneinfo import ZoneInfo

import lightgbm as lgb
import pandas as pd

from feature_schema import ACTIVITY_DTYPES, AVERAGE_COLUMNS, COMPACT_DTYPES, FEATURE_COLUMNS
from pipeline.database import HistoryNotReady, latest_history
from training_data import to_lightgbm_table

NYC = ZoneInfo("America/New_York")


class ModelManager:
    """Reload only an explicitly promoted bundle, between complete requests."""

    def __init__(self, root, default_model, feature_store):
        self.root, self.default_model, self.feature_store = Path(root), default_model, feature_store
        self.current = None
        self.active_version = None
        self.refresh()

    @property
    def model_version(self):
        return self.current.model_version if self.current else "not-ready"

    def refresh(self):
        import logging
        import re
        from pipeline.files import checksum, read_json
        try:
            path = self.root / "active.json"
            version = read_json(path)["version"] if path.exists() else None
            if version == self.active_version and self.current is not None:
                return
            if version is None:
                candidate = Predictor(self.default_model, self.feature_store)
            else:
                if not re.fullmatch(r"[A-Za-z0-9_-]+", version):
                    raise ValueError("Invalid promoted version name.")
                directory = (self.root / "versions" / version).resolve()
                if directory.parent != (self.root / "versions").resolve():
                    raise ValueError("Promoted model path is outside versions.")
                state = read_json(directory / "training_manifest.json")
                if state["status"] != "ready" or state["smoke"]:
                    raise ValueError("Promoted model must be a complete full-data bundle.")
                for name, digest in state["checksums"].items():
                    if checksum(directory / name) != digest:
                        raise ValueError("Promoted model checksum mismatch.")
                candidate = Predictor(directory, self.feature_store)
            self.current, self.active_version = candidate, version
            logging.getLogger(__name__).info("MODEL ACTIVE %s", candidate.model_version)
        except Exception:
            if self.current is None:
                # The fixed model is needed only before the first promotion.
                try:
                    self.current = Predictor(self.default_model, self.feature_store)
                except (FileNotFoundError,ValueError,lgb.basic.LightGBMError):
                    logging.getLogger(__name__).warning("Initial model is not ready; waiting for training")
                    return
            logging.getLogger(__name__).exception("Cannot activate selected model; retaining the current model")

    def predict(self, request):
        self.refresh()
        if self.current is None:
            raise ValueError("The initial model is not ready yet. Check history processing and training in Airflow.")
        return self.current.predict(request)


def forecast_interval(request):
    for key in ("request_id", "start_station_id", "requested_at"):
        if not isinstance(request.get(key), str) or not request[key].strip():
            raise ValueError(f"Request needs a nonempty {key} string.")
    if request.get("timezone") != "America/New_York":
        raise ValueError("timezone must be America/New_York.")
    instant = datetime.fromisoformat(request["requested_at"])
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ValueError("requested_at must include a UTC offset.")
    # Round in UTC to avoid nonexistent/ambiguous times at NYC DST changes.
    epoch = instant.astimezone(timezone.utc).timestamp()
    start = datetime.fromtimestamp(math.ceil(epoch / 300) * 300, timezone.utc)
    return start.astimezone(NYC), (start + timedelta(minutes=5)).astimezone(NYC)


def feature_frame(station_id, forecast_start, historical, station_ids):
    values = {name: float("nan") for name in [*AVERAGE_COLUMNS, *ACTIVITY_DTYPES]}
    values.update(historical)
    values.update(year=forecast_start.year, month=forecast_start.month, date=forecast_start.day,
                  weekday=forecast_start.weekday(), hour=forecast_start.hour, minute=forecast_start.minute)
    frame = pd.DataFrame([{name: values[name] for name in FEATURE_COLUMNS[1:]}])
    frame = frame.astype(COMPACT_DTYPES)
    frame.insert(0, "station_id", pd.Categorical([station_id], categories=station_ids))
    return frame


class FeatureStore:
    """Bounded station-profile cache; immutable build databases prevent mixed data."""

    def __init__(self, client, cache_size=256, fallback=None):
        self.client = client
        self.cache_size = cache_size
        self.cache = OrderedDict()
        self.fallback = fallback

    def fetch(self, station_id, forecast_start):
        forecast_month = forecast_start.date().replace(day=1)
        try:
            month, database = latest_history(self.client, forecast_month)
        except HistoryNotReady:
            if self.fallback is None:
                raise
            return self.fallback.fetch(station_id,forecast_start)
        # During initial backfill the packaged month can be newer than the first
        # published months. Switch to SQL only when equally recent/newer data is ready.
        if self.fallback and month < self.fallback.month < forecast_month:
            return self.fallback.fetch(station_id,forecast_start)
        key = (database, station_id)
        if key not in self.cache:
            network = self.client.query(f"SELECT network_outflow_prev_month FROM {database}.network_activity").first_row[0]
            activity = self.client.query_df(
                f"SELECT * FROM {database}.serving_activity WHERE station_id = {{station:String}}",
                parameters={"station": station_id},
            )
            profiles = self.client.query_df(
                f"SELECT * FROM {database}.weekday_profiles WHERE station_id = {{station:String}}",
                parameters={"station": station_id},
            )
            summary = activity.iloc[0].drop("station_id").to_dict() if len(activity) else {}
            summary["network_outflow_prev_month"] = network
            profile = profiles.set_index(["weekday", "slot"])[list(AVERAGE_COLUMNS)] if not profiles.empty else pd.DataFrame()
            self.cache[key] = (summary, profile)
            if len(self.cache) > self.cache_size:
                self.cache.popitem(last=False)
        self.cache.move_to_end(key)
        summary, profiles = self.cache[key]
        historical = dict(summary)
        slot = forecast_start.hour * 12 + forecast_start.minute // 5
        if not profiles.empty:
            historical.update(profiles.loc[(forecast_start.weekday(), slot)].to_dict())
        return historical, month, database


class Predictor:
    def __init__(self, model_dir, feature_store):
        model_dir = Path(model_dir)
        self.feature_store = feature_store
        self.models = {}
        self.station_ids = None
        for target in ("inflow", "outflow"):
            metadata = json.loads((model_dir / f"{target}_metadata.json").read_text())
            if metadata["feature_columns"] != FEATURE_COLUMNS:
                raise ValueError(f"{target} model feature schema does not match the service.")
            vocabulary = metadata["station_ids"]
            if len(set(vocabulary)) != len(vocabulary) or not all(isinstance(s, str) for s in vocabulary):
                raise ValueError("Invalid saved station vocabulary.")
            if self.station_ids is not None and vocabulary != self.station_ids:
                raise ValueError("Inflow and outflow station vocabularies differ.")
            self.station_ids = vocabulary
            booster = lgb.Booster(model_file=str(model_dir / f"lightgbm_{target}.txt"))
            if booster.feature_name() != FEATURE_COLUMNS:
                raise ValueError(f"{target} model file has unexpected feature names.")
            self.models[target] = booster
        # A digest distinguishes replaced files even if the directory name stays.
        import hashlib
        digest = hashlib.sha256()
        for path in sorted(model_dir.glob("*.txt")):
            digest.update(path.read_bytes())
        self.model_version = f"{model_dir.name}:{digest.hexdigest()[:12]}"

    def predict(self, request):
        start, end = forecast_interval(request)
        historical, history_month, build = self.feature_store.fetch(request["start_station_id"], start)
        frame = feature_frame(request["start_station_id"], start, historical, self.station_ids)
        table = to_lightgbm_table(frame)
        predictions = {name: float(model.predict(table, num_threads=1)[0]) for name, model in self.models.items()}
        if not all(math.isfinite(value) and value >= 0 for value in predictions.values()):
            raise RuntimeError("The model returned an invalid prediction.")
        return {
            "request_id": request["request_id"], "status": "ok", **predictions,
            "forecast_start": start.isoformat(), "forecast_end": end.isoformat(),
            "history_month": history_month.strftime("%Y-%m"), "feature_build": build,
            "model_version": self.model_version,
        }
