"""Локальный benchmark для одного пятиминутного интервала без сетевых вызовов."""

from time import perf_counter

from inference.frozen_features import load_bundle


def main():
    predictor = load_bundle("serving_bundle")
    requests = [
        {"request_id": str(i), "start_station_id": station,
         "requested_at": "2026-12-17T10:15:00-05:00", "timezone": "America/New_York"}
        for i, station in enumerate(sorted(predictor.feature_store.summary.index)[:100])
    ]
    for request in requests:
        predictor.predict(request)

    start = perf_counter()
    for _ in range(10):
        for request in requests:
            predictor.predict(request)
    elapsed = perf_counter() - start
    count = 10 * len(requests)
    print(f"{count} forecasts in {elapsed:.3f} s, {count / elapsed:.1f} forecasts/s")


if __name__ == "__main__":
    main()
