"""Small ClickHouse connection and published-dataset catalog."""

import os
import re
from pathlib import Path

import clickhouse_connect


class HistoryNotReady(ValueError):
    """The catalog has no eligible published history yet."""


def identifier(value):
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", value):
        raise ValueError(f"Invalid ClickHouse identifier: {value!r}")
    return value


def connect(connect_timeout=5, send_receive_timeout=300):
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "bike"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "bike-local"),
        connect_timeout=connect_timeout, send_receive_timeout=send_receive_timeout,
        # Docker may expose many host cores; tiny metadata reads do not need
        # that many parallel readers and their buffers on a 20 GB machine.
        settings={"max_threads":2},
    )


def catalog_database():
    return identifier(os.getenv("CLICKHOUSE_DATABASE", "bike"))


def availability_path():
    return Path("data/manifests") / f"{catalog_database()}_availability.json"


def initialize(client):
    database = catalog_database()
    client.command(f"CREATE DATABASE IF NOT EXISTS {database}")
    client.command(f"""
        CREATE TABLE IF NOT EXISTS {database}.ready_history (
            history_month Date, build_database String,
            ready_at DateTime64(6, 'UTC'), feature_schema UInt16
        ) ENGINE = MergeTree ORDER BY (history_month, ready_at, build_database)
    """)
    client.command(f"""
        CREATE TABLE IF NOT EXISTS {database}.history_sources (
            build_database String, source_fingerprint String, source_kind String DEFAULT 'unknown'
        ) ENGINE = MergeTree ORDER BY build_database
    """)
    client.command(f"ALTER TABLE {database}.history_sources ADD COLUMN IF NOT EXISTS source_kind String DEFAULT 'unknown'")


def ready_builds(client):
    """Keep every version: datasets pin versions, serving selects the newest."""
    return [dict(zip(("month", "database", "ready_at"), row)) for row in client.query(f"""
        SELECT history_month, build_database, ready_at
        FROM {catalog_database()}.ready_history WHERE feature_schema = 1
        ORDER BY history_month, ready_at, build_database
    """).result_rows]


def latest_history(client, forecast_month):
    rows = client.query(f"""
        SELECT history_month, build_database FROM {catalog_database()}.ready_history
        WHERE history_month < {{month:Date}} AND feature_schema = 1
        ORDER BY history_month DESC, ready_at DESC, build_database DESC LIMIT 1
    """, parameters={"month": forecast_month}).result_rows
    if not rows:
        raise HistoryNotReady("No complete historical month is ready for this forecast.")
    month, database = rows[0]
    return month, identifier(database)
