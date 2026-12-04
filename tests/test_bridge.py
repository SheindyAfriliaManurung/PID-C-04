import json
import sys
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.bridge import MqttKafkaBridge


class FakeFuture:
    def get(self, timeout=None):
        return {"partition": 0, "offset": 1}


class FakeProducer:
    def __init__(self):
        self.records = []

    def send(self, topic, key=None, value=None, headers=None):
        self.records.append(
            {
                "topic": topic,
                "key": key,
                "value": value,
                "headers": headers,
            }
        )
        return FakeFuture()


class MqttKafkaBridgeTest(unittest.TestCase):
    def test_forwards_original_delivery_and_identity_to_kafka(self):
        producer = FakeProducer()
        bridge = MqttKafkaBridge(producer)
        payload = {
            "device_id": "FRIDGE-001",
            "device_type": "medicine_fridge",
            "location_id": "PHARMACY-F1",
            "timestamp": "2026-12-04T10:00:00+00:00",
            "event_id": "reading-123",
            "delivery_id": "delivery-456",
            "data": {"temp_c": 4.0},
        }
        body = json.dumps(payload).encode()

        bridge.forward_message("hospital/medicine_fridge/PHARMACY-F1", body)

        self.assertEqual(len(producer.records), 1)
        record = producer.records[0]
        self.assertEqual(record["topic"], "hospital.readings")
        self.assertEqual(record["key"], b"FRIDGE-001")
        self.assertEqual(record["value"], body)
        self.assertIn(
            ("mqtt_topic", b"hospital/medicine_fridge/PHARMACY-F1"),
            record["headers"],
        )

    def test_rejects_payload_without_logical_event_identity(self):
        producer = FakeProducer()
        bridge = MqttKafkaBridge(producer)
        payload = {
            "device_id": "FRIDGE-001",
            "device_type": "medicine_fridge",
            "location_id": "PHARMACY-F1",
            "timestamp": "2026-12-04T10:00:00+00:00",
            "delivery_id": "delivery-456",
            "data": {"temp_c": 4.0},
        }

        with self.assertRaisesRegex(ValueError, "event_id"):
            bridge.forward_message(
                "hospital/medicine_fridge/PHARMACY-F1",
                json.dumps(payload).encode(),
            )

        self.assertEqual(producer.records, [])


if __name__ == "__main__":
    unittest.main()
