"""Request history lives in the existing ClickHouse server."""

import os

from pipeline.database import connect, identifier


def database():
    return identifier(os.getenv("MONITORING_DATABASE", "bike_monitoring"))


def initialize_events(client):
    name = database()
    client.command(f"CREATE DATABASE IF NOT EXISTS {name}")
    # ReplacingMergeTree keeps the latest version of a repeated request ID.
    # TTL (time to live) asks ClickHouse to remove records after 30 days.
    client.command(f"""
        CREATE TABLE IF NOT EXISTS {name}.inference_events (
            request_id String, recorded_at DateTime64(6, 'UTC'),
            station_id String, status LowCardinality(String),
            inflow Nullable(Float64), outflow Nullable(Float64),
            duration_ms Float64, model_version String,
            history_month String, feature_build String,
            forecast_start Nullable(DateTime64(6, 'UTC')),
            forecast_end Nullable(DateTime64(6, 'UTC')),
            error_category LowCardinality(String)
        ) ENGINE = ReplacingMergeTree(recorded_at)
        ORDER BY request_id
        TTL toDateTime(recorded_at) + INTERVAL 30 DAY
    """)
    # Existing installations gain the availability fields without losing events.
    for column, kind in {
        "horizon_minutes":"UInt8 DEFAULT 5",
        "current_available":"Nullable(UInt32)",
        "predicted_available":"Nullable(Float64)",
        "availability_limit":"Nullable(UInt32)",
        "availability_reported_at":"Nullable(DateTime64(6, 'UTC'))",
    }.items():
        client.command(f"ALTER TABLE {name}.inference_events ADD COLUMN IF NOT EXISTS {column} {kind}")
    # FINAL collapses Kafka replays immediately, without waiting for merges.
    # The explicit time predicate hides expired rows before physical TTL cleanup.
    client.command(f"""
        CREATE OR REPLACE VIEW {name}.inference_requests AS
        SELECT * FROM {name}.inference_events FINAL
        WHERE recorded_at >= now() - INTERVAL 30 DAY
    """)


def main():
    client = connect()
    try:
        initialize_events(client)
        # Grafana needs SELECT access, plus permission to set a query timeout.
        client.command("""
            CREATE USER IF NOT EXISTS grafana_reader
            IDENTIFIED BY {password:String}
            SETTINGS readonly = 1,
                     max_execution_time = 30 CHANGEABLE_IN_READONLY,
                     max_memory_usage = 1000000000
        """, parameters={"password":os.getenv("GRAFANA_CLICKHOUSE_PASSWORD","grafana-local")})
        client.command(f"GRANT SELECT ON {database()}.* TO grafana_reader")
        print(f"Monitoring ready: {database()}, read-only user grafana_reader")
    finally:
        client.close()


if __name__ == "__main__":
    main()
