"""Hospital telemetry simulator with controlled MQTT fault injection."""

from __future__ import annotations

import argparse
import copy
import json
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol


@dataclass(frozen=True)
class Device:
    device_id: str
    device_type: str
    location_id: str


@dataclass
class FaultCounts:
    null_temp_c: float = 0.01
    implausible_temp_c: float = 0.01
    duplicate: float = 0.01


@dataclass
class RecordedFaultCounts:
    null_temp_c: int = 0
    implausible_temp_c: int = 0
    duplicate: int = 0


class Publisher(Protocol):
    def publish(self, topic: str, payload: str) -> Any:
        ...


class MQTTPublisher:
    def __init__(self, broker: str, port: int) -> None:
        try:
            import paho.mqtt.client as mqtt
        except ImportError as exc:
            raise RuntimeError(
                "paho-mqtt is required for MQTT publishing"
            ) from exc

        self._client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self._client.connect(broker, port)
        self._client.loop_start()

    def publish(self, topic: str, payload: str) -> Any:
        return self._client.publish(topic, payload, qos=1)


def build_devices() -> list[Device]:
    devices: list[Device] = []

    room_locations = [
        "ICU-A",
        "ICU-B",
        "ICU-C",
        "ICU-D",
        "OR-1",
        "OR-2",
        "OR-3",
        "OR-4",
    ]
    for index, location_id in enumerate(room_locations, start=1):
        devices.append(Device(f"ROOM-{index:03d}", "room", location_id))

    fridge_locations = [
        "PHARMACY-F1",
        "PHARMACY-F2",
        "PHARMACY-F3",
        "PHARMACY-F4",
        "VACCINE-F1",
        "VACCINE-F2",
        "VACCINE-F3",
        "VACCINE-F4",
    ]
    for index, location_id in enumerate(fridge_locations, start=1):
        devices.append(
            Device(f"FRIDGE-{index:03d}", "medicine_fridge", location_id)
        )

    for index in range(1, 5):
        devices.append(
            Device(f"UPS-{index:03d}", "ups", f"POWER-PANEL-{index}")
        )

    return devices


class HospitalSimulator:
    def __init__(
        self,
        fault_rates: FaultCounts | None = None,
        publisher: Publisher | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self.fault_rates = fault_rates or FaultCounts()
        self.publisher = publisher
        self.rng = rng or random.Random()
        self.recorded_fault_counts = RecordedFaultCounts()

    def generate_reading(
        self,
        device: Device,
        timestamp: datetime | None = None,
    ) -> dict[str, Any]:
        event_time = timestamp or datetime.now(timezone.utc)
        event_id = str(uuid.uuid4())
        injected_faults: list[str] = []

        if device.device_type == "room":
            data = {
                "temp_c": round(self.rng.uniform(20.0, 24.0), 2),
                "humidity_pct": round(self.rng.uniform(40.0, 60.0), 2),
                "positive_pressure": True,
            }
            if self.rng.random() < self.fault_rates.null_temp_c:
                data["temp_c"] = None
                self.recorded_fault_counts.null_temp_c += 1
                injected_faults.append("null_temp_c")
        elif device.device_type == "medicine_fridge":
            data = {
                "temp_c": round(self.rng.uniform(2.0, 8.0), 2),
                "door_open": self.rng.random() < 0.1,
            }
            if self.rng.random() < self.fault_rates.null_temp_c:
                data["temp_c"] = None
                self.recorded_fault_counts.null_temp_c += 1
                injected_faults.append("null_temp_c")
            elif self.rng.random() < self.fault_rates.implausible_temp_c:
                data["temp_c"] = -40.0
                self.recorded_fault_counts.implausible_temp_c += 1
                injected_faults.append("implausible_temp_c")
        else:
            data = {
                "load_pct": round(self.rng.uniform(10.0, 79.0), 2),
                "battery_pct": round(self.rng.uniform(50.0, 100.0), 2),
                "on_battery": self.rng.random() < 0.05,
            }

        payload = {
            "device_id": device.device_id,
            "device_type": device.device_type,
            "location_id": device.location_id,
            "timestamp": event_time.isoformat(),
            "event_id": event_id,
            "delivery_id": str(uuid.uuid4()),
            "data": data,
            "fault_injected": injected_faults,
        }
        return payload

    def generate_deliveries(
        self,
        device: Device,
        timestamp: datetime | None = None,
    ) -> list[dict[str, Any]]:
        payload = self.generate_reading(device, timestamp)
        deliveries = [payload]

        if self.rng.random() < self.fault_rates.duplicate:
            payload["fault_injected"].append("duplicate_delivery")
            deliveries.append(self.make_duplicate(payload))

        return deliveries

    def make_duplicate(self, payload: dict[str, Any]) -> dict[str, Any]:
        duplicate = copy.deepcopy(payload)
        duplicate["delivery_id"] = str(uuid.uuid4())
        self.recorded_fault_counts.duplicate += 1
        return duplicate

    def publish(self, payload: dict[str, Any]) -> Any:
        if self.publisher is None:
            raise RuntimeError("No MQTT publisher configured")

        device_type = payload["device_type"]
        location_id = payload["location_id"]
        topic = f"hospital/{device_type}/{location_id}"
        return self.publisher.publish(topic, json.dumps(payload, ensure_ascii=False))

    def run(self, interval_seconds: float = 1.0) -> None:
        if self.publisher is None:
            raise RuntimeError("No MQTT publisher configured")

        running = True

        def stop(_signum: int, _frame: Any) -> None:
            nonlocal running
            running = False

        signal.signal(signal.SIGINT, stop)
        signal.signal(signal.SIGTERM, stop)

        while running:
            for device in build_devices():
                for payload in self.generate_deliveries(device):
                    self.publish(payload)
            time.sleep(interval_seconds)

        print(
            json.dumps(
                {
                    "injected_fault_counts": {
                        "null_temp_c": self.recorded_fault_counts.null_temp_c,
                        "implausible_temp_c": (
                            self.recorded_fault_counts.implausible_temp_c
                        ),
                        "duplicate": self.recorded_fault_counts.duplicate,
                    }
                }
            ),
            file=sys.stderr,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish simulated hospital telemetry to MQTT"
    )
    parser.add_argument("--broker", default="localhost")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--null-temp-rate", type=float, default=0.01)
    parser.add_argument("--implausible-temp-rate", type=float, default=0.01)
    parser.add_argument("--duplicate-rate", type=float, default=0.01)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    publisher = MQTTPublisher(args.broker, args.port)
    fault_rates = FaultCounts(
        null_temp_c=args.null_temp_rate,
        implausible_temp_c=args.implausible_temp_rate,
        duplicate=args.duplicate_rate,
    )
    simulator = HospitalSimulator(fault_rates=fault_rates, publisher=publisher)
    simulator.run(args.interval)


if __name__ == "__main__":
    main()
