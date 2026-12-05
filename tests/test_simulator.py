import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.simulator import (
    FaultCounts,
    HospitalSimulator,
    build_devices,
)


class HospitalSimulatorTest(unittest.TestCase):
    def test_build_devices_creates_exact_hospital_device_profile(self):
        devices = build_devices()

        self.assertEqual(len(devices), 20)
        self.assertEqual(
            sum(device.device_type == "room" for device in devices),
            8,
        )
        self.assertEqual(
            sum(device.device_type == "medicine_fridge" for device in devices),
            8,
        )
        self.assertEqual(
            sum(device.device_type == "ups" for device in devices),
            4,
        )

    def test_generate_reading_has_required_payload_fields_and_logical_event_id(self):
        simulator = HospitalSimulator(fault_rates=FaultCounts())
        device = build_devices()[0]

        payload = simulator.generate_reading(device, datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc))

        self.assertEqual(payload["device_id"], device.device_id)
        self.assertEqual(payload["device_type"], device.device_type)
        self.assertEqual(payload["location_id"], device.location_id)
        self.assertIn("timestamp", payload)
        self.assertIn("data", payload)
        self.assertIn("event_id", payload)
        self.assertIn("fault_injected", payload)

    def test_duplicate_delivery_keeps_event_id_and_has_transmission_id(self):
        simulator = HospitalSimulator(fault_rates=FaultCounts())
        device = build_devices()[0]

        payload = simulator.generate_reading(device)
        duplicate = simulator.make_duplicate(payload)

        self.assertEqual(duplicate["event_id"], payload["event_id"])
        self.assertNotEqual(duplicate["delivery_id"], payload["delivery_id"])

    def test_configurable_fault_rates_record_null_implausible_and_duplicate_counts(self):
        null_simulator = HospitalSimulator(
            fault_rates=FaultCounts(null_temp_c=1.0)
        )
        implausible_simulator = HospitalSimulator(
            fault_rates=FaultCounts(
                null_temp_c=0.0,
                implausible_temp_c=1.0,
            )
        )
        device = next(
            device
            for device in build_devices()
            if device.device_type == "medicine_fridge"
        )

        null_payload = null_simulator.generate_reading(device)
        implausible_payload = implausible_simulator.generate_reading(device)
        duplicate = implausible_simulator.make_duplicate(implausible_payload)

        self.assertIsNone(null_payload["data"]["temp_c"])
        self.assertEqual(null_simulator.recorded_fault_counts.null_temp_c, 1)
        self.assertEqual(implausible_payload["data"]["temp_c"], -40.0)
        self.assertEqual(implausible_simulator.recorded_fault_counts.implausible_temp_c, 1)
        self.assertEqual(implausible_simulator.recorded_fault_counts.duplicate, 1)
        self.assertEqual(duplicate["event_id"], implausible_payload["event_id"])

    def test_mqtt_publish_uses_device_topic_and_json(self):
        publisher = Mock()
        simulator = HospitalSimulator(publisher=publisher)
        device = build_devices()[0]

        payload = simulator.generate_reading(device)
        simulator.publish(payload)

        publisher.publish.assert_called_once()
        topic = publisher.publish.call_args.args[0]
        payload_arg = publisher.publish.call_args.args[1]
        self.assertEqual(topic, f"hospital/{device.device_type}/{device.location_id}")
        self.assertIn('"device_id"', payload_arg)

    def test_duplicate_fault_can_return_original_and_duplicate_deliveries(self):
        rng = Mock()
        rng.uniform.side_effect = [22.0, 50.0]
        rng.random.side_effect = [1.0, 0.0]
        simulator = HospitalSimulator(
            fault_rates=FaultCounts(duplicate=1.0),
            rng=rng,
        )
        device = build_devices()[0]

        deliveries = simulator.generate_deliveries(device)

        self.assertEqual(len(deliveries), 2)
        self.assertEqual(deliveries[0]["event_id"], deliveries[1]["event_id"])
        self.assertNotEqual(deliveries[0]["delivery_id"], deliveries[1]["delivery_id"])
        self.assertIn("duplicate_delivery", deliveries[0]["fault_injected"])
        self.assertEqual(
            deliveries[0]["fault_injected"],
            deliveries[1]["fault_injected"],
        )


if __name__ == "__main__":
    unittest.main()
