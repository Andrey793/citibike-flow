"""Best-effort request recording; a bounded background queue protects forecasts."""

from datetime import datetime, timezone
import json
import logging
from queue import Empty, Full, Queue
from threading import Event, Thread

from monitoring.database import database, initialize_events
from pipeline.database import connect

log = logging.getLogger(__name__)


def utc_timestamp(value):
    if value is None:
        return None
    return datetime.fromisoformat(value).astimezone(timezone.utc)


def build_event(message, response, duration_ms, model_version):
    """Use named fields so the event is easy to read and change."""
    try:
        request = json.loads(message.value())
    except (ValueError, TypeError, UnicodeDecodeError):
        request = {}
    if not isinstance(request, dict):
        request = {}
    response = response or {}

    # Even invalid messages need an identity, so a Kafka replay counts once.
    request_id = response.get("request_id") or f"kafka:{message.topic()}:{message.partition()}:{message.offset()}"
    station = request.get("start_station_id")
    status = response.get("status", "error")
    horizon = request.get("horizon_minutes",5)
    if isinstance(horizon,bool) or not isinstance(horizon,int) or horizon not in range(5,61,5):
        horizon = 5
    return {
        "request_id": request_id,
        "recorded_at": datetime.now(timezone.utc),
        "station_id": station if isinstance(station, str) else "",
        "status": status,
        "inflow": response.get("inflow"),
        "outflow": response.get("outflow"),
        "duration_ms": duration_ms,
        "model_version": model_version,
        "history_month": response.get("history_month", ""),
        "feature_build": response.get("feature_build", ""),
        "forecast_start": utc_timestamp(response.get("forecast_start")),
        "forecast_end": utc_timestamp(response.get("forecast_end")),
        "error_category": "" if status == "ok" else response.get("error_category", "invalid_request"),
        "horizon_minutes": horizon,
        "current_available": response.get("current_available"),
        "predicted_available": response.get("predicted_available"),
        "availability_limit": response.get("availability_limit"),
        "availability_reported_at": utc_timestamp(response.get("availability_reported_at")),
    }


class EventRecorder:
    """The request handler adds events to a queue; one thread saves them.

    Flush every five seconds, using at most 100 events per database insert.
    The queue holds at most 1,000 events so an outage cannot use unlimited RAM.
    """

    def __init__(self, flush_seconds=5):
        self.pending = Queue(maxsize=1000)
        self.stopping = Event()
        self.flush_seconds = flush_seconds
        self.thread = Thread(target=self.run, name="inference-events", daemon=True)
        self.thread.start()

    def record(self, message, response, duration_ms, model_version):
        try:
            self.pending.put_nowait(build_event(message, response, duration_ms, model_version))
        except Full:
            log.warning("Monitoring queue full; dropping one event")
        except Exception:
            log.exception("Could not build monitoring event")

    def run(self):
        # This connection belongs to the background thread only.
        self.client = None
        try:
            # wait() sleeps between flushes and wakes immediately on shutdown.
            while not self.stopping.wait(self.flush_seconds):
                self.flush()
            self.flush()  # Save remaining events during a normal shutdown.
        finally:
            if self.client is not None:
                self.client.close()

    def flush(self):
        while True:
            events = []
            for _ in range(100):
                try:
                    events.append(self.pending.get_nowait())
                except Empty:
                    break
            if not events:
                return
            try:
                if self.client is None:
                    self.client = connect(connect_timeout=2, send_receive_timeout=3)
                    initialize_events(self.client)
                # ClickHouse expects rows plus column names. Keep this conversion
                # here; the rest of the code works with named dictionaries.
                columns = list(events[0])
                rows = [[event[column] for column in columns] for event in events]
                self.client.insert(f"{database()}.inference_events", rows, column_names=columns)
            except Exception:
                log.exception("Monitoring write failed; dropped %s events", len(events))
                if self.client is not None:
                    self.client.close()
                    self.client = None

    def close(self):
        self.stopping.set()
        self.thread.join(timeout=10)
