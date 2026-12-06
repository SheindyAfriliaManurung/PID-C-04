"""Generate deterministic seven-day sensor history in MongoDB."""

from __future__ import annotations

import argparse
import logging
import os
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

from .simulator import Device, build_devices
from .storage_config import mongo_database, mongo_uri

_UUID_NAMESPACE = uuid.UUID("0bc48f97-c19a-43ef-bc72-12fc818f03b7")


@dataclass(frozen=True)
class FaultRates:
    null_temp: float = 0.01
    implausible_temp: float = 0.01
    duplicate_delivery: float = 0.01


@dataclass
class FaultCounts:
    null_temp: int = 0
    implausible_temp: int = 0
    duplicate_delivery: int = 0


def _rate(value: str, name: str) -> float:
    rate = float(value)
    if not 0 <= rate <= 1:
        raise ValueError(f"{name} must be between 0 and 1")
    return rate


def make_backfill_reading(
    device: Device,
    timestamp: datetime,
    rng: random.Random,
    *,
    rates: FaultRates,
    counts: FaultCounts,
    offset_minutes: int,
) -> list[dict[str, Any]]:
    if device.device_type == "room":
        data: dict[str, Any] = {
            "temp_c": round(rng.uniform(20.0, 24.0), 2),
            "humidity_pct": round(rng.uniform(40.0, 60.0), 2),
            "positive_pressure": True,
        }
    elif device.device_type == "medicine_fridge":
        data = {
            "temp_c": round(rng.uniform(2.0, 8.0), 2),
            "door_open": rng.random() < 0.1,
        }
        if device.device_id == "FRIDGE-001" and 6 <= offset_minutes < 13:
            data["temp_c"] = 9.5
        elif device.device_id == "FRIDGE-002" and 60 <= offset_minutes < 91:
            data["temp_c"] = 9.5
    else:
        data = {
            "load_pct": round(rng.uniform(10.0, 79.0), 2),
            "battery_pct": round(rng.uniform(50.0, 100.0), 2),
            "on_battery": rng.random() < 0.05,
        }

    faults: list[str] = []
    if device.device_type in {"room", "medicine_fridge"} and rng.random() < rates.null_temp:
        data["temp_c"] = None
        faults.append("null_temp_c")
        counts.null_temp += 1
    elif (
        device.device_type == "medicine_fridge"
        and rng.random() < rates.implausible_temp
    ):
        data["temp_c"] = -40.0
        faults.append("implausible_temp_c")
        counts.implausible_temp += 1

    event_time = timestamp.astimezone(timezone.utc).isoformat()
    event_id = str(
        uuid.uuid5(
            _UUID_NAMESPACE,
            f"backfill-reading|{device.device_id}|{event_time}",
        )
    )
    reading = {
        "device_id": device.device_id,
        "device_type": device.device_type,
        "location_id": device.location_id,
        "timestamp": event_time,
        "event_id": event_id,
        "delivery_id": str(uuid.uuid5(_UUID_NAMESPACE, f"{event_id}|delivery|1")),
        "data": data,
        "fault_injected": faults,
    }

    deliveries = [reading]
    if rng.random() < rates.duplicate_delivery:
        faults.append("duplicate_delivery")
        duplicate = {
            **reading,
            "delivery_id": str(uuid.uuid5(_UUID_NAMESPACE, f"{event_id}|delivery|2")),
        }
        deliveries.append(duplicate)
        counts.duplicate_delivery += 1
    return deliveries


def generate_backfill(
    *,
    end_time: datetime,
    days: int = 7,
    interval: timedelta = timedelta(minutes=1),
    seed: int = 2026,
    rates: FaultRates = FaultRates(),
    counts: FaultCounts | None = None,
) -> Iterator[dict[str, Any]]:
    if days < 7:
        raise ValueError("Backfill must cover at least seven days")
    if interval <= timedelta(0):
        raise ValueError("Backfill interval must be positive")
    if end_time.tzinfo is None:
        raise ValueError("Backfill end_time must be timezone-aware")
    counts = counts if counts is not None else FaultCounts()
    rng = random.Random(seed)
    end = end_time.astimezone(timezone.utc).replace(second=0, microsecond=0)
    start = end - timedelta(days=days)
    devices = build_devices()
    cursor = start
    while cursor < end:
        offset_minutes = int((cursor - start).total_seconds() // 60)
        for device in devices:
            yield from make_backfill_reading(
                device,
                cursor,
                rng,
                rates=rates,
                counts=counts,
                offset_minutes=offset_minutes,
            )
        cursor += interval


def _parse_time(value: str) -> datetime:
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("BACKFILL_END_TIME must be ISO 8601") from error
    if timestamp.tzinfo is None:
        raise ValueError("BACKFILL_END_TIME must include a timezone")
    return timestamp


def run_backfill() -> None:
    from pymongo import MongoClient, UpdateOne

    days = max(7, int(os.getenv("BACKFILL_DAYS", "7")))
    interval_minutes = max(1, int(os.getenv("BACKFILL_INTERVAL_MINUTES", "1")))
    end_value = os.getenv("BACKFILL_END_TIME")
    end_time = (
        _parse_time(end_value)
        if end_value
        else datetime.now(timezone.utc).replace(second=0, microsecond=0)
    )
    rates = FaultRates(
        null_temp=_rate(os.getenv("FAULT_RATE_MISSING", "0.01"), "FAULT_RATE_MISSING"),
        implausible_temp=_rate(
            os.getenv("FAULT_RATE_OUT_OF_RANGE", "0.01"),
            "FAULT_RATE_OUT_OF_RANGE",
        ),
        duplicate_delivery=_rate(
            os.getenv("FAULT_RATE_DUPLICATE", "0.01"),
            "FAULT_RATE_DUPLICATE",
        ),
    )
    counts = FaultCounts()
    client = MongoClient(mongo_uri(), serverSelectionTimeoutMS=10000)
    try:
        client.admin.command("ping")
        collection = client[mongo_database()]["raw_deliveries"]
        collection.create_index("delivery_id", unique=True)
        collection.create_index([("event_id", 1), ("timestamp", 1)])
        operations = []
        total = 0
        for reading in generate_backfill(
            end_time=end_time,
            days=days,
            interval=timedelta(minutes=interval_minutes),
            seed=int(os.getenv("BACKFILL_SEED", "2026")),
            rates=rates,
            counts=counts,
        ):
            operations.append(
                UpdateOne(
                    {"delivery_id": reading["delivery_id"]},
                    {"$setOnInsert": reading},
                    upsert=True,
                )
            )
            total += 1
            if len(operations) >= 1000:
                collection.bulk_write(operations, ordered=False)
                operations.clear()
        if operations:
            collection.bulk_write(operations, ordered=False)
        logger.info(
            "Backfill: %d Deliveries over %d days; injected null=%d, "
            "implausible=%d, duplicate Readings=%d",
            total,
            days,
            counts.null_temp,
            counts.implausible_temp,
            counts.duplicate_delivery,
        )
    finally:
        client.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=None)
    return parser.parse_args()


logger = logging.getLogger(__name__)


def main() -> None:
    args = parse_args()
    if args.days is not None:
        os.environ["BACKFILL_DAYS"] = str(args.days)
    run_backfill()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
