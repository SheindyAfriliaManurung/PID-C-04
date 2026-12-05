"""Batch data-quality ETL from MongoDB into the hospital warehouse."""

from __future__ import annotations

import logging
import math
import os
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import mysql.connector
import pandas as pd
import psycopg2
from pymongo import MongoClient

from .cold_chain_metrics import daily_cold_chain_metrics
from .data_quality import quality_issues
from .storage_config import mongo_database, mongo_uri

logger = logging.getLogger(__name__)


def _mysql_master() -> tuple[dict[str, dict[str, Any]], dict[str, float], dict[str, str]]:
    connection = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        database=os.getenv("MYSQL_DATABASE", "hospital_master"),
        user=os.getenv("MYSQL_USER", "hospital"),
        password=os.getenv("MYSQL_PASSWORD", "hospital"),
        connection_timeout=10,
    )
    try:
        cursor = connection.cursor()
        cursor.execute(
            "SELECT location_id, location_type FROM location_master WHERE active = TRUE"
        )
        locations = {location_id: location_type for location_id, location_type in cursor.fetchall()}
        cursor.execute(
            """
            SELECT device_id, device_type, location_id,
                   plausibility_min_temp_c, plausibility_max_temp_c
            FROM device_master
            WHERE active = TRUE
            """
        )
        devices = {
            device_id: {
                "device_type": device_type,
                "location_id": location_id,
                "plausibility_min_temp_c": (
                    float(minimum) if minimum is not None else None
                ),
                "plausibility_max_temp_c": (
                    float(maximum) if maximum is not None else None
                ),
            }
            for device_id, device_type, location_id, minimum, maximum in cursor.fetchall()
        }
        cursor.execute(
            "SELECT threshold_name, threshold_value FROM operating_threshold"
        )
        thresholds = {name: float(value) for name, value in cursor.fetchall()}
        cursor.close()
    finally:
        connection.close()

    required = {
        "cold_chain_min_temp_c",
        "cold_chain_max_temp_c",
        "cold_chain_warning_minutes",
        "cold_chain_critical_minutes",
        "max_observation_gap_minutes",
    }
    missing = required.difference(thresholds)
    if missing:
        raise RuntimeError(f"MySQL master data is missing thresholds: {sorted(missing)}")
    if not devices or not locations:
        raise RuntimeError("MySQL master data must contain active devices and locations")
    for device_id, device in devices.items():
        if device["location_id"] not in locations:
            raise RuntimeError(f"Device {device_id} references an unknown location")
        if device["device_type"] in {"room", "medicine_fridge"}:
            minimum = device["plausibility_min_temp_c"]
            maximum = device["plausibility_max_temp_c"]
            if minimum is None or maximum is None or minimum >= maximum:
                raise RuntimeError(f"Device {device_id} has invalid plausibility bounds")
    return devices, thresholds, locations


def _postgres():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        dbname=os.getenv("POSTGRES_DB", "warehouse"),
        user=os.getenv("POSTGRES_USER", "warehouse"),
        password=os.getenv("POSTGRES_PASSWORD", "warehouse"),
    )


def _parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def _event_groups(deliveries: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for delivery in deliveries:
        event_id = delivery.get("event_id")
        if isinstance(event_id, str) and event_id:
            grouped.setdefault(event_id, []).append(delivery)
        else:
            logger.warning("Ignoring Delivery with missing event_id")
    return grouped


def _faults_for_event(
    event_deliveries: list[dict[str, Any]],
    device: dict[str, Any],
) -> tuple[set[str], set[str]]:
    injected = {
        fault
        for delivery in event_deliveries
        for fault in (
            delivery.get("fault_injected")
            if isinstance(delivery.get("fault_injected"), list)
            else []
        )
    }
    record = event_deliveries[0]
    data = record.get("data") if isinstance(record.get("data"), dict) else {}
    temperature = data.get("temp_c")
    device_type = device["device_type"]
    if "fault_injected" not in record:
        if device_type in {"room", "medicine_fridge"} and data.get("temp_c") is None:
            injected.add("null_temp_c")
        if (
            device_type == "medicine_fridge"
            and isinstance(temperature, (int, float))
            and not isinstance(temperature, bool)
            and (
                temperature < device["plausibility_min_temp_c"]
                or temperature > device["plausibility_max_temp_c"]
            )
        ):
            injected.add("implausible_temp_c")
    if len(event_deliveries) > 1:
        injected.add("duplicate_delivery")

    caught: set[str] = set()
    if device_type in {"room", "medicine_fridge"} and temperature is None:
        caught.add("null_temp_c")
    if (
        device_type == "medicine_fridge"
        and isinstance(temperature, (int, float))
        and not isinstance(temperature, bool)
        and (
            temperature < device["plausibility_min_temp_c"]
            or temperature > device["plausibility_max_temp_c"]
        )
    ):
        caught.add("implausible_temp_c")
    if len(event_deliveries) > 1:
        caught.add("duplicate_delivery")
    return injected, caught


def _time_dimension(cursor: Any, event_time: datetime, timezone_info: ZoneInfo) -> int:
    local_hour = event_time.astimezone(timezone_info).replace(
        minute=0, second=0, microsecond=0
    )
    time_key = int(local_hour.strftime("%Y%m%d%H"))
    cursor.execute(
        """
        INSERT INTO dim_time
            (time_key, full_date, year, month, day, hour, day_of_week, is_weekend)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (time_key) DO NOTHING
        """,
        (
            time_key,
            local_hour.date(),
            local_hour.year,
            local_hour.month,
            local_hour.day,
            local_hour.hour,
            local_hour.weekday(),
            local_hour.weekday() >= 5,
        ),
    )
    return time_key


def _clean_readings(
    event_groups: dict[str, list[dict[str, Any]]],
    devices: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int], dict[str, int]]:
    fault_types = ("null_temp_c", "implausible_temp_c", "duplicate_delivery")
    injected_counts = {fault: 0 for fault in fault_types}
    caught_counts = {fault: 0 for fault in fault_types}
    clean: list[dict[str, Any]] = []

    for event_id, deliveries in event_groups.items():
        deliveries.sort(key=lambda item: item.get("delivery_id", ""))
        record = dict(deliveries[0])
        device_id = record.get("device_id")
        master_device = devices.get(device_id)
        if master_device is None:
            logger.warning("Ignoring event %s with unknown device_id", event_id)
            continue

        record["device_type"] = master_device["device_type"]
        record["location_id"] = master_device["location_id"]
        plausibility = {
            "plausibility_min_temp_c": master_device["plausibility_min_temp_c"],
            "plausibility_max_temp_c": master_device["plausibility_max_temp_c"],
        }
        issues = set(quality_issues(record, {**master_device, **plausibility}))
        injected, caught = _faults_for_event(deliveries, master_device)
        for fault in fault_types:
            injected_counts[fault] += int(fault in injected)
            caught_counts[fault] += int(fault in caught)

        event_time = _parse_timestamp(record.get("timestamp"))
        if event_time is None:
            issues.add("invalid_format")
        if issues:
            continue

        data = record["data"]
        clean.append(
            {
                "event_id": event_id,
                "device_id": device_id,
                "device_type": master_device["device_type"],
                "location_id": master_device["location_id"],
                "event_time": event_time,
                "temp_c": data.get("temp_c"),
                "humidity_pct": data.get("humidity_pct"),
                "load_pct": data.get("load_pct"),
                "battery_pct": data.get("battery_pct"),
                "on_battery": data.get("on_battery", False),
            }
        )
    return clean, injected_counts, caught_counts


def run_etl(**_context: Any) -> None:
    devices, thresholds, locations = _mysql_master()
    timezone_name = os.getenv("REPORT_TIMEZONE", "Asia/Jakarta")
    timezone_info = ZoneInfo(timezone_name)
    window_end = datetime.now(timezone.utc)
    window_start = window_end - timedelta(days=7)
    max_gap = timedelta(minutes=thresholds["max_observation_gap_minutes"])

    client = MongoClient(mongo_uri(), serverSelectionTimeoutMS=10000)
    try:
        database = client[mongo_database()]
        deliveries = list(
            database.raw_deliveries.find(
                {"timestamp": {"$gte": window_start.isoformat()}},
                {"_id": 0},
            ).sort([("timestamp", 1), ("device_id", 1), ("delivery_id", 1)])
        )
        alert_events = list(
            database.raw_alerts.find(
                {"timestamp": {"$gte": window_start.isoformat()}},
                {"_id": 0},
            ).sort([("timestamp", 1), ("event_id", 1)])
        )
    finally:
        client.close()

    event_groups = _event_groups(deliveries)
    clean_readings, injected_counts, caught_counts = _clean_readings(
        event_groups, devices
    )
    frame = pd.DataFrame(clean_readings)
    hourly = pd.DataFrame()
    if not frame.empty:
        frame["event_time_local"] = pd.to_datetime(
            frame["event_time"], utc=True
        ).dt.tz_convert(timezone_info)
        frame["hour_start"] = frame["event_time_local"].dt.floor("h")
        frame["temp_c"] = pd.to_numeric(frame["temp_c"], errors="coerce")
        frame["humidity_pct"] = pd.to_numeric(frame["humidity_pct"], errors="coerce")
        frame["load_pct"] = pd.to_numeric(frame["load_pct"], errors="coerce")
        frame["battery_pct"] = pd.to_numeric(frame["battery_pct"], errors="coerce")
        frame["on_battery_count"] = frame["on_battery"].map(
            lambda value: int(value is True)
        )
        hourly = (
            frame.groupby(
                ["device_id", "device_type", "location_id", "hour_start"],
                dropna=False,
            )
            .agg(
                reading_count=("event_id", "nunique"),
                avg_temp_c=("temp_c", "mean"),
                min_temp_c=("temp_c", "min"),
                max_temp_c=("temp_c", "max"),
                avg_humidity_pct=("humidity_pct", "mean"),
                avg_load_pct=("load_pct", "mean"),
                avg_battery_pct=("battery_pct", "mean"),
                ups_on_battery_reading_count=("on_battery_count", "sum"),
            )
            .reset_index()
        )

    connection = _postgres()
    try:
        with connection:
            with connection.cursor() as cursor:
                for location_id, location_type in locations.items():
                    cursor.execute(
                        """
                        INSERT INTO dim_location (location_id, location_type)
                        VALUES (%s, %s)
                        ON CONFLICT (location_id) DO UPDATE SET
                            location_type = EXCLUDED.location_type
                        """,
                        (location_id, location_type),
                    )
                for device_id, device in devices.items():
                    cursor.execute(
                        """
                        INSERT INTO dim_device (device_id, device_type, location_id)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (device_id) DO UPDATE SET
                            device_type = EXCLUDED.device_type,
                            location_id = EXCLUDED.location_id
                        """,
                        (device_id, device["device_type"], device["location_id"]),
                    )

                for row in hourly.itertuples(index=False):
                    event_time = row.hour_start.to_pydatetime()
                    time_key = _time_dimension(cursor, event_time, timezone_info)
                    cursor.execute(
                        """
                        INSERT INTO fact_reading_hourly
                            (device_id, location_id, time_key, hour_start, reading_count,
                             avg_temp_c, min_temp_c, max_temp_c, avg_humidity_pct,
                             avg_load_pct, avg_battery_pct, ups_on_battery_reading_count)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (device_id, hour_start) DO UPDATE SET
                            location_id = EXCLUDED.location_id,
                            time_key = EXCLUDED.time_key,
                            reading_count = EXCLUDED.reading_count,
                            avg_temp_c = EXCLUDED.avg_temp_c,
                            min_temp_c = EXCLUDED.min_temp_c,
                            max_temp_c = EXCLUDED.max_temp_c,
                            avg_humidity_pct = EXCLUDED.avg_humidity_pct,
                            avg_load_pct = EXCLUDED.avg_load_pct,
                            avg_battery_pct = EXCLUDED.avg_battery_pct,
                            ups_on_battery_reading_count =
                                EXCLUDED.ups_on_battery_reading_count,
                            loaded_at = CURRENT_TIMESTAMP
                        """,
                        (
                            row.device_id,
                            row.location_id,
                            time_key,
                            event_time,
                            int(row.reading_count),
                            _nullable_float(row.avg_temp_c),
                            _nullable_float(row.min_temp_c),
                            _nullable_float(row.max_temp_c),
                            _nullable_float(row.avg_humidity_pct),
                            _nullable_float(row.avg_load_pct),
                            _nullable_float(row.avg_battery_pct),
                            int(row.ups_on_battery_reading_count),
                        ),
                    )

                fridge_readings: dict[str, pd.DataFrame] = {}
                if not frame.empty:
                    fridge_frame = frame[
                        frame["device_type"] == "medicine_fridge"
                    ]
                    fridge_readings = {
                        device_id: device_frame
                        for device_id, device_frame in fridge_frame.groupby("device_id")
                    }

                daily_metrics_by_device = {
                    device_id: daily_cold_chain_metrics(
                        (
                            (row.event_time, float(row.temp_c))
                            for row in device_frame.itertuples(index=False)
                        ),
                        minimum_c=thresholds["cold_chain_min_temp_c"],
                        maximum_c=thresholds["cold_chain_max_temp_c"],
                        timezone_name=timezone_name,
                        max_gap=max_gap,
                    )
                    for device_id, device_frame in fridge_readings.items()
                }

                report_date = window_start.astimezone(timezone_info).date()
                last_report_date = window_end.astimezone(timezone_info).date()
                while report_date <= last_report_date:
                    empty_metrics = {
                        "reading_count": 0,
                        "observed_seconds": 0,
                        "compliant_seconds": 0,
                        "compliance_pct": None,
                        "excursion_count": 0,
                        "estimated_excursion_minutes": 0,
                    }
                    for device_id, master in devices.items():
                        if master["device_type"] != "medicine_fridge":
                            continue
                        metrics = daily_metrics_by_device.get(
                            device_id, {}
                        ).get(report_date, empty_metrics)
                        cursor.execute(
                            """
                            INSERT INTO fact_cold_chain_daily
                                (device_id, location_id, report_date, reading_count,
                                 observed_seconds, compliant_seconds, compliance_pct,
                                 excursion_count, estimated_excursion_minutes)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                            ON CONFLICT (device_id, report_date) DO UPDATE SET
                                location_id = EXCLUDED.location_id,
                                reading_count = EXCLUDED.reading_count,
                                observed_seconds = EXCLUDED.observed_seconds,
                                compliant_seconds = EXCLUDED.compliant_seconds,
                                compliance_pct = EXCLUDED.compliance_pct,
                                excursion_count = EXCLUDED.excursion_count,
                                estimated_excursion_minutes =
                                    EXCLUDED.estimated_excursion_minutes,
                                loaded_at = CURRENT_TIMESTAMP
                            """,
                            (
                                device_id,
                                master["location_id"],
                                report_date,
                                metrics["reading_count"],
                                metrics["observed_seconds"],
                                metrics["compliant_seconds"],
                                metrics["compliance_pct"],
                                metrics["excursion_count"],
                                metrics["estimated_excursion_minutes"],
                            ),
                        )
                    report_date += timedelta(days=1)

                for alert in alert_events:
                    device_id = alert.get("device_id")
                    master = devices.get(device_id)
                    event_time = _parse_timestamp(alert.get("timestamp"))
                    started_at = _parse_timestamp(alert.get("episode_started_at"))
                    event_id = alert.get("event_id")
                    source_event_id = alert.get("source_event_id")
                    episode_id = alert.get("episode_id")
                    severity = alert.get("severity")
                    active = alert.get("active")
                    temperature = alert.get("temperature_c")
                    duration = alert.get("episode_duration_seconds", 0)
                    if (
                        master is None
                        or event_time is None
                        or started_at is None
                        or not isinstance(event_id, str)
                        or not isinstance(episode_id, str)
                        or not episode_id
                        or not isinstance(source_event_id, str)
                        or severity not in {"warning", "critical", "recovery"}
                        or not isinstance(active, bool)
                        or isinstance(temperature, bool)
                        or not isinstance(temperature, (int, float))
                        or not math.isfinite(temperature)
                        or isinstance(duration, bool)
                        or not isinstance(duration, (int, float))
                        or not math.isfinite(duration)
                        or duration < 0
                    ):
                        logger.warning("Skipping malformed or unknown alert event")
                        continue
                    alert_type = (
                        "cold_chain_recovery"
                        if severity == "recovery"
                        else "cold_chain_excursion"
                    )
                    time_key = _time_dimension(cursor, event_time, timezone_info)
                    cursor.execute(
                        """
                        INSERT INTO fact_alert
                            (alert_event_id, episode_id, device_id, location_id, time_key,
                             alert_type, severity, active, started_at, event_time,
                             duration_seconds, temperature_c, source_event_id)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (alert_event_id) DO UPDATE SET
                            episode_id = EXCLUDED.episode_id,
                            device_id = EXCLUDED.device_id,
                            location_id = EXCLUDED.location_id,
                            time_key = EXCLUDED.time_key,
                            alert_type = EXCLUDED.alert_type,
                            severity = EXCLUDED.severity,
                            active = EXCLUDED.active,
                            started_at = EXCLUDED.started_at,
                            event_time = EXCLUDED.event_time,
                            duration_seconds = EXCLUDED.duration_seconds,
                            temperature_c = EXCLUDED.temperature_c,
                            source_event_id = EXCLUDED.source_event_id,
                            loaded_at = CURRENT_TIMESTAMP
                        """,
                        (
                            event_id,
                            episode_id,
                            device_id,
                            master["location_id"],
                            time_key,
                            alert_type,
                            severity,
                            active,
                            started_at,
                            event_time,
                            float(duration),
                            float(temperature),
                            source_event_id,
                        ),
                    )

                for fault_type in injected_counts:
                    cursor.execute(
                        """
                        INSERT INTO fact_quality_report
                            (fault_type, injected_count, caught_count, total_raw_deliveries)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (
                            fault_type,
                            injected_counts[fault_type],
                            caught_counts[fault_type],
                            len(deliveries),
                        ),
                    )
    finally:
        connection.close()

    logger.info(
        "ETL processed %d Deliveries / %d logical Readings; injected=%s; caught=%s",
        len(deliveries),
        len(event_groups),
        injected_counts,
        caught_counts,
    )


def _nullable_float(value: Any) -> float | None:
    return None if pd.isna(value) else float(value)
