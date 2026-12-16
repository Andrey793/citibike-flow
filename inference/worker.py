"""Sequential Kafka worker with reply acknowledgement before offset commit."""

import json
import logging
import os
import signal
import time

from confluent_kafka import Consumer, KafkaError, Producer

from inference.predictor import FeatureStore, ModelManager
from inference.events import EventRecorder
from inference.availability import AvailabilityPredictor
from bike_api import BikeAPI
from pipeline.database import connect, initialize

log = logging.getLogger(__name__)


def handle_message(payload, predictor):
    """Return a correlated error, or None for an uncorrelatable poison message."""
    try:
        request = json.loads(payload)
    except (ValueError, TypeError, UnicodeDecodeError):
        log.warning("Skipping request with invalid JSON")
        return None
    if not isinstance(request, dict) or not isinstance(request.get("request_id"), str) or not request["request_id"].strip():
        log.warning("Skipping request without a usable request_id")
        return None
    try:
        return predictor.predict(request)
    except ValueError as error:
        return {"request_id": request["request_id"], "status": "error", "error": str(error),
                "error_category":"validation_or_history"}
    except Exception:
        log.exception("Prediction failed request_id=%s", request["request_id"])
        return {"request_id": request["request_id"], "status": "error",
                "error": "Prediction service could not process this request. Please try again.",
                "error_category":"prediction_error"}


def publish_reply(producer, topic, response, timeout=15):
    delivery = []
    producer.produce(topic, key=response["request_id"].encode(),
                     value=json.dumps(response, allow_nan=False).encode(),
                     on_delivery=lambda error, message: delivery.append(error))
    deadline = time.monotonic() + timeout
    while not delivery and time.monotonic() < deadline:
        producer.poll(min(0.1, max(0, deadline - time.monotonic())))
    if not delivery or delivery[0] is not None:
        raise RuntimeError(f"Reply was not acknowledged: {delivery[0] if delivery else 'timeout'}")


def process_message(message, predictor, producer, consumer, answer_topic, recorder=None):
    started = time.monotonic()
    response = handle_message(message.value(), predictor)
    if response is not None:
        publish_reply(producer, answer_topic, response)
    consumer.commit(message=message, asynchronous=False)
    duration_ms = (time.monotonic() - started) * 1000
    if recorder is not None:
        recorder.record(message,response,duration_ms,predictor.model_version)
    if response is not None:
        log.info("Answered request_id=%s status=%s history_month=%s elapsed_ms=%.1f", response["request_id"],
                 response["status"], response.get("history_month"), duration_ms)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client = None
    bundle = os.getenv("SERVING_BUNDLE")
    if bundle:
        from inference.frozen_features import load_bundle
        flow_predictor = load_bundle(bundle)
    else:
        client = connect()
        initialize(client)
        fallback = None
        if os.getenv("FALLBACK_BUNDLE"):
            from inference.frozen_features import FrozenFeatureStore, bundle_manifest
            directory = os.environ["FALLBACK_BUNDLE"]
            fallback = FrozenFeatureStore(directory,bundle_manifest(directory))
        flow_predictor = ModelManager(os.getenv("MODEL_ROOT", "models"),
                                     os.getenv("MODEL_DIR", "models/lightgbm_2025"), FeatureStore(client,fallback=fallback))
    predictor = AvailabilityPredictor(flow_predictor, BikeAPI())
    brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
    producer = Producer({"bootstrap.servers": brokers, "enable.idempotence": True,
                         "message.timeout.ms": 10000})
    consumer = Consumer({
        "bootstrap.servers": brokers,
        "group.id": os.getenv("KAFKA_GROUP_ID", "bike-demand-inference"),
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer.subscribe([os.getenv("KAFKA_REQ_TOPIC", "inference.requests")])
    answer_topic = os.getenv("KAFKA_ANS_TOPIC", "inference.answers")
    recorder = EventRecorder() if client is not None else None
    log.info("READY model=%s; waiting for requests", predictor.model_version)
    try:
        while not stopping:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    log.error("Kafka consumer: %s", message.error())
                continue
            # A transport/commit failure exits the process. Restart replays the
            # uncommitted request instead of skipping ahead to a later offset.
            process_message(message, predictor, producer, consumer, answer_topic, recorder)
    finally:
        consumer.close()
        producer.flush(5)
        if recorder is not None:
            recorder.close()
        if client is not None:
            client.close()


if __name__ == "__main__":
    main()
