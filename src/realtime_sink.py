"""Salin data real-time dari Kafka ke PostgreSQL untuk dashboard Grafana."""

from __future__ import annotations

import json
import logging
import os
import time

import psycopg2

logger = logging.getLogger(__name__)

READINGS_TOPIC = "hospital.readings"
ALERTS_TOPIC = "hospital.alerts"
AGGREGATES_TOPIC = "hospital.aggregates"

DDL = (
    """
    CREATE TABLE IF NOT EXISTS realtime_latest (
        device_id VARCHAR(40) PRIMARY KEY,
        device_type VARCHAR(40) NOT NULL,
        location_id VARCHAR(40) NOT NULL,
        reading_ts TIMESTAMPTZ NOT NULL,
        temp_c DOUBLE PRECISION,
        humidity_pct DOUBLE PRECISION,
        door_open BOOLEAN,
        load_pct DOUBLE PRECISION,
        battery_pct DOUBLE PRECISION,
        on_battery BOOLEAN
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS realtime_alert (
        event_id TEXT PRIMARY KEY,
        device_id VARCHAR(40) NOT NULL,
        location_id VARCHAR(40) NOT NULL,
        alert_ts TIMESTAMPTZ NOT NULL,
        severity VARCHAR(20) NOT NULL,
        active BOOLEAN,
        episode_id TEXT,
        episode_duration_seconds DOUBLE PRECISION,
        temperature_c DOUBLE PRECISION
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_realtime_alert_dev ON realtime_alert (device_id, alert_ts)",
    """
    CREATE TABLE IF NOT EXISTS realtime_aggregate (
        window_minutes INTEGER NOT NULL,
        window_start TIMESTAMPTZ NOT NULL,
        window_end TIMESTAMPTZ NOT NULL,
        location_id VARCHAR(40) NOT NULL,
        reading_count INTEGER,
        room_temp_avg_c DOUBLE PRECISION,
        ups_on_battery_reading_count INTEGER,
        PRIMARY KEY (window_minutes, window_start, location_id)
    )
    """,
)

UPSERT_LATEST = """
INSERT INTO realtime_latest (device_id, device_type, location_id, reading_ts,
    temp_c, humidity_pct, door_open, load_pct, battery_pct, on_battery)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (device_id) DO UPDATE SET
    reading_ts = EXCLUDED.reading_ts,
    temp_c = COALESCE(EXCLUDED.temp_c, realtime_latest.temp_c),
    humidity_pct = COALESCE(EXCLUDED.humidity_pct, realtime_latest.humidity_pct),
    door_open = COALESCE(EXCLUDED.door_open, realtime_latest.door_open),
    load_pct = COALESCE(EXCLUDED.load_pct, realtime_latest.load_pct),
    battery_pct = COALESCE(EXCLUDED.battery_pct, realtime_latest.battery_pct),
    on_battery = COALESCE(EXCLUDED.on_battery, realtime_latest.on_battery)
WHERE realtime_latest.reading_ts <= EXCLUDED.reading_ts
"""

INSERT_ALERT = """
INSERT INTO realtime_alert (event_id, device_id, location_id, alert_ts, severity,
    active, episode_id, episode_duration_seconds, temperature_c)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""

UPSERT_AGGREGATE = """
INSERT INTO realtime_aggregate (window_minutes, window_start, window_end, location_id,
    reading_count, room_temp_avg_c, ups_on_battery_reading_count)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (window_minutes, window_start, location_id) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    reading_count = EXCLUDED.reading_count,
    room_temp_avg_c = EXCLUDED.room_temp_avg_c,
    ups_on_battery_reading_count = EXCLUDED.ups_on_battery_reading_count
"""


def _num(value):
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


def _temp(value):
    number = _num(value)
    if number is not None and -30 <= number <= 60:
        return number
    return None


def _bool(value):
    return value if isinstance(value, bool) else None


def save_reading(cur, record):
    data = record.get("data") or {}
    cur.execute(
        UPSERT_LATEST,
        (
            record["device_id"],
            record["device_type"],
            record["location_id"],
            record["timestamp"],
            _temp(data.get("temp_c")),
            _num(data.get("humidity_pct")),
            _bool(data.get("door_open")),
            _num(data.get("load_pct")),
            _num(data.get("battery_pct")),
            _bool(data.get("on_battery")),
        ),
    )


def save_alert(cur, record):
    cur.execute(
        INSERT_ALERT,
        (
            record["event_id"],
            record["device_id"],
            record["location_id"],
            record["timestamp"],
            record["severity"],
            _bool(record.get("active")),
            record.get("episode_id"),
            _num(record.get("episode_duration_seconds")),
            _num(record.get("temperature_c")),
        ),
    )


def save_aggregate(cur, record):
    if record.get("record_type") != "window_aggregate":
        return
    cur.execute(
        UPSERT_AGGREGATE,
        (
            record["window_minutes"],
            record["window_start"],
            record["window_end"],
            record["location_id"],
            record.get("reading_count"),
            _num(record.get("room_temp_avg_c")),
            record.get("ups_on_battery_reading_count"),
        ),
    )


HANDLERS = {
    READINGS_TOPIC: save_reading,
    ALERTS_TOPIC: save_alert,
    AGGREGATES_TOPIC: save_aggregate,
}


def connect():
    while True:
        try:
            conn = psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "localhost"),
                dbname=os.getenv("POSTGRES_DB", "warehouse"),
                user=os.getenv("POSTGRES_USER", "warehouse"),
                password=os.getenv("POSTGRES_PASSWORD", "warehouse"),
            )
            conn.autocommit = True
            return conn
        except psycopg2.OperationalError as error:
            logger.warning("PostgreSQL belum siap: %s", error)
            time.sleep(3)


def main() -> None:
    from kafka import KafkaConsumer

    conn = connect()
    cur = conn.cursor()
    for statement in DDL:
        cur.execute(statement)

    consumer = KafkaConsumer(
        *HANDLERS,
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(","),
        group_id="hospital-realtime-sink",
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    logger.info("Realtime sink siap: %s", ", ".join(HANDLERS))
    try:
        for message in consumer:
            try:
                record = json.loads(message.value.decode("utf-8"))
                HANDLERS[message.topic](cur, record)
            except (KeyError, ValueError, TypeError, psycopg2.DataError) as error:
                logger.warning("Pesan dilewati (%s): %s", message.topic, error)
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
