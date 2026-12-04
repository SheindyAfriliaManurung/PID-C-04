"""Forward MQTT hospital deliveries to Kafka without changing their payload."""

from __future__ import annotations

import argparse
import json
from typing import Any, Protocol


class KafkaProducerProtocol(Protocol):
    def send(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        headers: list[tuple[str, bytes]],
    ) -> Any:
        ...


class MqttKafkaBridge:
    def __init__(
        self,
        producer: KafkaProducerProtocol,
        kafka_topic: str = "hospital.readings",
        send_timeout_seconds: float = 10.0,
    ) -> None:
        self.producer = producer
        self.kafka_topic = kafka_topic
        self.send_timeout_seconds = send_timeout_seconds

    def forward_message(self, mqtt_topic: str, payload: bytes | str) -> None:
        raw_payload = payload.encode("utf-8") if isinstance(payload, str) else payload

        try:
            reading = json.loads(raw_payload)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise ValueError("MQTT payload must be valid JSON") from exc

        if not isinstance(reading, dict):
            raise ValueError("MQTT payload must be a JSON object")

        required_fields = (
            "device_id",
            "device_type",
            "location_id",
            "timestamp",
            "event_id",
            "delivery_id",
            "data",
        )
        for field in required_fields:
            if field not in reading:
                raise ValueError(f"MQTT payload is missing {field}")

        if not isinstance(reading["device_id"], str) or not reading["device_id"]:
            raise ValueError("MQTT payload device_id must be a non-empty string")
        if not isinstance(reading["event_id"], str) or not reading["event_id"]:
            raise ValueError("MQTT payload event_id must be a non-empty string")
        if not isinstance(reading["data"], dict):
            raise ValueError("MQTT payload data must be a JSON object")

        future = self.producer.send(
            self.kafka_topic,
            key=reading["device_id"].encode("utf-8"),
            value=raw_payload,
            headers=[("mqtt_topic", mqtt_topic.encode("utf-8"))],
        )
        future.get(timeout=self.send_timeout_seconds)

    def on_message(self, _client: Any, _userdata: Any, message: Any) -> None:
        self.forward_message(message.topic, message.payload)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Forward MQTT hospital telemetry deliveries to Kafka"
    )
    parser.add_argument("--mqtt-host", default="localhost")
    parser.add_argument("--mqtt-port", type=int, default=1883)
    parser.add_argument("--mqtt-topic", default="hospital/#")
    parser.add_argument("--kafka-bootstrap-servers", default="localhost:9092")
    parser.add_argument("--kafka-topic", default="hospital.readings")
    parser.add_argument("--send-timeout-seconds", type=float, default=10.0)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    try:
        import paho.mqtt.client as mqtt
        from kafka import KafkaProducer
    except ImportError as exc:
        raise RuntimeError(
            "Install project dependencies with `python3 -m pip install -r requirements.txt`"
        ) from exc

    producer = KafkaProducer(
        bootstrap_servers=args.kafka_bootstrap_servers.split(","),
        acks="all",
        retries=5,
    )
    bridge = MqttKafkaBridge(
        producer,
        kafka_topic=args.kafka_topic,
        send_timeout_seconds=args.send_timeout_seconds,
    )
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_message = bridge.on_message

    def subscribe_to_hospital_topics(
        mqtt_client: Any,
        _userdata: Any,
        _connect_flags: Any,
        _reason_code: Any,
        _properties: Any,
    ) -> None:
        result, _message_id = mqtt_client.subscribe(args.mqtt_topic, qos=1)
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT subscribe failed with code {result}")

    client.on_connect = subscribe_to_hospital_topics
    try:
        client.connect(args.mqtt_host, args.mqtt_port)
        client.loop_forever()
    finally:
        client.disconnect()
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
