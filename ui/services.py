"""Kafka transport, validated replies, and the lifetime of one forecast request."""

from concurrent.futures import Future
from dataclasses import dataclass, field
from datetime import datetime
import json
import logging
import math
from numbers import Real
import os
from threading import RLock
import time
from uuid import uuid4
from zoneinfo import ZoneInfo

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
import streamlit as st
from bike_api import BikeAPI

logger = logging.getLogger(__name__)
NYC_TIMEZONE = ZoneInfo("America/New_York")
KAFKA_BROKER = os.getenv("KAFKA_BROKERS", "kafka:19092")
KAFKA_REQ_TOPIC = os.getenv("KAFKA_REQ_TOPIC", "inference.requests")
KAFKA_ANS_TOPIC = os.getenv("KAFKA_ANS_TOPIC", "inference.answers")


def nyc_now():
    return datetime.now(NYC_TIMEZONE)


@st.cache_data
def load_station_catalog():
    """One API metadata fetch per app process, or until manually refreshed."""
    return BikeAPI().stations()


def build_request(station_id, horizon_minutes=5):
    if not isinstance(station_id, str) or not station_id.strip():
        raise ValueError("Select a start station.")
    if isinstance(horizon_minutes, bool) or not isinstance(horizon_minutes,int) or horizon_minutes not in range(5, 61, 5):
        raise ValueError("Select a forecast period from 5 to 60 minutes.")
    return {
        "request_id": str(uuid4()),
        "start_station_id": station_id,
        "requested_at": nyc_now().isoformat(timespec="seconds"),
        "timezone": NYC_TIMEZONE.key,
        "horizon_minutes": horizon_minutes,
    }


def parse_response(payload):
    """Return a validated success/error reply, or raise ValueError for bad data."""
    try:
        response = json.loads(payload)
    except (ValueError, TypeError, UnicodeDecodeError) as error:
        raise ValueError("Reply must contain valid JSON.") from error
    if not isinstance(response, dict):
        raise ValueError("Reply must be a JSON object.")
    request_id = response.get("request_id")
    if not isinstance(request_id, str) or not request_id.strip():
        raise ValueError("Reply needs a nonempty request_id.")
    if response.get("status") == "error":
        error = response.get("error")
        if not isinstance(error, str) or not error.strip():
            raise ValueError("Error replies need a nonempty error message.")
        return {"request_id": request_id, "status": "error", "error": error}
    if response.get("status") != "ok":
        raise ValueError("Reply status must be 'ok' or 'error'.")
    validated = {"request_id": request_id, "status": "ok"}
    if "predicted_available" in response:
        required = {"current_available","availability_limit","availability_reported_at","horizon_minutes"}
        if not required <= response.keys():
            raise ValueError("Availability reply is incomplete.")
    for name in ("inflow", "outflow", "current_available", "predicted_available", "availability_limit"):
        if name not in response and name not in ("inflow", "outflow"):
            continue  # Older replies remain readable during a rolling update.
        value = response.get(name)
        if isinstance(value, bool) or not isinstance(value, Real):
            raise ValueError(f"{name} must be a finite nonnegative number.")
        try:
            value = float(value)
        except (OverflowError, ValueError) as error:
            raise ValueError(f"{name} is outside the supported numeric range.") from error
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"{name} must be a finite nonnegative number.")
        validated[name] = value
    for name in ("forecast_start", "forecast_end", "history_month", "feature_build", "model_version", "availability_reported_at"):
        if name in response:
            if not isinstance(response[name], str) or not response[name].strip():
                raise ValueError(f"{name} must be a nonempty string.")
            validated[name] = response[name]
    if "horizon_minutes" in response:
        horizon = response["horizon_minutes"]
        if isinstance(horizon, bool) or not isinstance(horizon, int) or horizon not in range(5,61,5):
            raise ValueError("Invalid forecast horizon in reply.")
        validated["horizon_minutes"] = horizon
    if "predicted_available" in validated and validated["predicted_available"] > validated["availability_limit"]:
        raise ValueError("Availability prediction exceeds its limit.")
    return validated


class ReplyReceiver:
    """One session's consumer. Only accept submissions after offsets are pinned.

    Capture numeric end offsets at the first assignment instead of relying on a
    later resolution of OFFSET_END. On reassignment resume the next unread offset
    so an in-flight reply is not skipped. Polling and close share a lock because
    Streamlit's resource-release hook can run outside the session's script thread.
    """

    def __init__(self, consumer_factory=Consumer):
        self.ready = False
        self.error = None
        self._closed = False
        self._lock = RLock()
        self._pending_assignment = None
        self._next_offsets = {}
        self.consumer = consumer_factory({
            "bootstrap.servers": KAFKA_BROKER,
            "security.protocol": "PLAINTEXT",
            "group.id": f"ui-{uuid4()}",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
            "error_cb": self._on_error,
        })
        try:
            self.consumer.subscribe([KAFKA_ANS_TOPIC], on_assign=self._on_assign, on_revoke=self._on_revoke)
        except Exception:
            self.consumer.close()
            raise

    def _on_error(self, error):
        logger.error("Kafka reply receiver error: %s", error)
        self.error = str(error)

    def _on_assign(self, consumer, partitions):
        self.ready = False
        self._pending_assignment = partitions
        self._establish_offsets()

    def _on_revoke(self, consumer, partitions):
        self.ready = False
        self._pending_assignment = None

    def _establish_offsets(self):
        if self._pending_assignment is None:
            return
        offsets = []
        try:
            for partition in self._pending_assignment:
                key = (partition.topic, partition.partition)
                if key not in self._next_offsets:
                    _, end = self.consumer.get_watermark_offsets(partition, timeout=1.0, cached=False)
                    self._next_offsets[key] = end
                offsets.append(TopicPartition(*key, self._next_offsets[key]))
            self.consumer.assign(offsets)
        except (KafkaException, RuntimeError) as error:
            # Keep submissions disabled and retry on the next fragment tick.
            self.error = str(error)
            logger.warning("Cannot establish reply offsets yet: %s", error)
            return
        self._pending_assignment = None
        self.ready = bool(offsets)
        self.error = None

    def poll_responses(self, max_messages=100):
        """Drain a bounded batch, including while idle; never wait for a reply."""
        with self._lock:
            if self._closed:
                return []
            self._establish_offsets()
            responses = []
            deadline = time.monotonic() + 0.05
            for _ in range(max_messages):
                try:
                    message = self.consumer.poll(timeout=0)
                except (KafkaException, RuntimeError) as error:
                    self._on_error(error)
                    break
                if message is None:
                    break
                error = message.error()
                if error:
                    if error.code() != KafkaError._PARTITION_EOF:
                        self._on_error(error)
                    continue
                if not self.ready:
                    # A failed assignment is retried before accepting submissions.
                    continue
                key = (message.topic(), message.partition())
                self._next_offsets[key] = message.offset() + 1
                if message.value() is not None:
                    try:
                        responses.append(parse_response(message.value()))
                    except ValueError as error:
                        logger.warning("Ignoring invalid prediction reply: %s", error)
                if time.monotonic() >= deadline:
                    break
            return responses

    def close(self):
        with self._lock:
            if not self._closed:
                self._closed = True
                self.ready = False
                self.consumer.close()


def close_receiver(receiver):
    receiver.close()


@st.cache_resource(scope="session", on_release=close_receiver)
def get_reply_receiver():
    return ReplyReceiver()


@st.cache_resource
def get_producer():
    return Producer({"bootstrap.servers": KAFKA_BROKER, "security.protocol": "PLAINTEXT"})


@dataclass
class ForecastRequest:
    request: dict
    started_at: float = field(default_factory=time.monotonic)
    status: str = "waiting"
    answer: dict | None = None
    error: str | None = None
    # Future is thread-safe. A delivery callback may run in another session's
    # producer.poll(), so it must not read or write st.session_state.
    delivery: Future = field(default_factory=Future)

    def advance(self, responses, timeout_seconds=30, now=None):
        if self.status != "waiting":
            return
        now = time.monotonic() if now is None else now
        if now - self.started_at >= timeout_seconds:
            self.status = "timed_out"
            self.error = "No prediction arrived before the request timed out. You can try again."
            return
        for response in responses:
            if response["request_id"] != self.request["request_id"]:
                continue
            if response["status"] == "error":
                self.status, self.error = "failed", response["error"]
            else:
                self.status, self.answer = "ready", response
            return
        if self.delivery.done():
            error = self.delivery.result()
            if error is not None:
                self.status = "failed"
                self.error = f"Kafka could not deliver this request: {error}"


def submit_request(producer, station_id, horizon_minutes=5):
    job = ForecastRequest(build_request(station_id, horizon_minutes))
    delivery = job.delivery

    def on_delivery(error, message):
        # Capture only the request's Future, not a Streamlit session or widget.
        if not delivery.done():
            delivery.set_result(str(error) if error else None)

    try:
        producer.produce(
            topic=KAFKA_REQ_TOPIC,
            key=station_id.encode("utf-8"),
            value=json.dumps(job.request).encode("utf-8"),
            on_delivery=on_delivery,
        )
    except (BufferError, KafkaException, RuntimeError) as error:
        logger.error("Cannot queue forecast request: %s", error)
        job.status = "failed"
        job.error = f"Could not queue the forecast request: {error}"
    return job
