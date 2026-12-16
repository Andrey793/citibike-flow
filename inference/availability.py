"""Combine live inventory with whole-bin flow forecasts."""

from datetime import datetime, timedelta, timezone
import math

from inference.predictor import ModelManager, forecast_interval


class AvailabilityPredictor:
    def __init__(self, flow_predictor, api):
        self.flow_predictor, self.api = flow_predictor, api

    @property
    def model_version(self):
        return self.flow_predictor.model_version

    def predict(self, request):
        start, _ = forecast_interval(request)
        minutes = request.get("horizon_minutes", 5)
        if isinstance(minutes, bool) or not isinstance(minutes, int) or minutes not in range(5, 61, 5):
            raise ValueError("horizon_minutes must be 5, 10, ..., 60.")
        requested = datetime.fromisoformat(request["requested_at"])
        if abs((datetime.now(timezone.utc) - requested.astimezone(timezone.utc)).total_seconds()) > 120:
            raise ValueError("This request is too old or its clock is incorrect. Submit a new forecast.")
        model = self.flow_predictor
        if isinstance(model, ModelManager):
            model.refresh()
            model = model.current  # One model version for the entire request.
            if model is None:
                raise ValueError("The initial model is not ready yet. Check history processing and training in Airflow.")
        live = self.api.availability(request["start_station_id"])
        # Step in UTC so daylight-saving transitions still cover real five-minute bins.
        total_inflow, total_outflow = 0.0, 0.0
        history = []
        for offset in range(0, minutes, 5):
            instant = start.astimezone(timezone.utc) + timedelta(minutes=offset)
            answer = model.predict({**request, "requested_at": instant.isoformat()})
            total_inflow += answer["inflow"]
            total_outflow += answer["outflow"]
            history.append({"month": answer["history_month"], "build": answer["feature_build"]})
        raw_available = live["current_available"] + total_inflow - total_outflow
        if not math.isfinite(raw_available):
            raise ValueError("The model returned an invalid availability estimate.")
        available = max(0.0, min(float(live["availability_limit"]), raw_available))
        end = start.astimezone(timezone.utc) + timedelta(minutes=minutes)
        return {
            "request_id": request["request_id"], "status": "ok",
            "horizon_minutes": minutes, **live, "predicted_available": available,
            "inflow": total_inflow, "outflow": total_outflow,
            "forecast_start": start.isoformat(), "forecast_end": end.astimezone(start.tzinfo).isoformat(),
            "history_month": history[0]["month"], "feature_build": history[0]["build"],
            "history_sources": list({(h["month"],h["build"]):h for h in history}.values()),
            "model_version": model.model_version,
        }
