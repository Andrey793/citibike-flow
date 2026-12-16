# Frontend

See the [project README](../README.md) for both Docker Compose launch options.
The full stack shows forecasts and shared ClickHouse request history. The
serving-only variant shows forecasts using the packaged historical features.

The producer is cached with `st.cache_resource`. Each browser session owns a
reply consumer with a unique group and matches replies by request ID. A
0.5-second Streamlit fragment polls Kafka and updates pending request state;
the clock and database history use separate fragments. A timeout ends UI
waiting after 30 seconds; it does not cancel work already queued in Kafka.

Stations come from the cached live GBFS catalog. Requests capture New York
time when submitted, rather than using a timestamp left over from a page rerun.
The contract on `inference.requests` is:

```json
{"request_id":"<UUID>","start_station_id":"5550.05","requested_at":"2026-12-07T10:12:00-05:00","timezone":"America/New_York","horizon_minutes":30}
```

The worker replies on `inference.answers` with the same `request_id`, a
`status` of `ok` or `error`, and either forecast fields or an error message.
Original station/time and actual historical source stay visible with results.

For local development in a separate UI environment, start Kafka and run:

```bash
pip install -r ui/requirements.txt
KAFKA_BROKERS=localhost:9092 streamlit run ui/app.py
```

Local UI runs omit database history unless `CLICKHOUSE_URL`,
`CLICKHOUSE_HISTORY_USER` and `CLICKHOUSE_HISTORY_PASSWORD` are set. The Compose
full stack supplies these and uses the monitoring database's read-only account.
History queries bind user filters as SQL parameters and return at most 100 rows.
