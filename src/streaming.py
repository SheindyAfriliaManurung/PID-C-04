"""Spark Structured Streaming jobs for hospital readings and alert state."""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

if __package__:
    from .excursions import FridgeExcursionDetector
else:
    from excursions import FridgeExcursionDetector


def build_windowed_aggregates(readings: Any, window_minutes: int) -> Any:
    if window_minutes not in (1, 15):
        raise ValueError("window_minutes must be 1 or 15")

    from pyspark.sql import functions as F

    if readings.isStreaming:
        deduplicated = (
            readings.withWatermark("event_time", "15 minutes")
            .dropDuplicatesWithinWatermark(["event_id"])
        )
    else:
        deduplicated = readings.dropDuplicates(["event_id"])

    return deduplicated.groupBy(
        F.window(F.col("event_time"), f"{window_minutes} minutes"),
        F.col("location_id"),
    ).agg(
        F.count(F.lit(1)).alias("reading_count"),
        F.avg(
            F.when(F.col("device_type") == "room", F.col("temp_c"))
        ).alias("room_temp_avg_c"),
        F.avg(
            F.when(
                F.col("device_type") == "medicine_fridge",
                F.col("temp_c"),
            )
        ).alias("fridge_temp_avg_c"),
        F.avg(
            F.when(F.col("device_type") == "ups", F.col("load_pct"))
        ).alias("ups_load_avg_pct"),
        F.avg(
            F.when(F.col("device_type") == "ups", F.col("battery_pct"))
        ).alias("ups_battery_avg_pct"),
        F.sum(
            F.when(
                (F.col("device_type") == "ups")
                & F.col("on_battery"),
                1,
            ).otherwise(0)
        ).alias("ups_on_battery_reading_count"),
    )


def aggregate_rows_for_kafka(aggregates: Any, window_minutes: int) -> Any:
    from pyspark.sql import functions as F

    value = F.to_json(
        F.struct(
            F.lit("window_aggregate").alias("record_type"),
            F.lit(window_minutes).alias("window_minutes"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("location_id"),
            F.col("reading_count"),
            F.col("room_temp_avg_c"),
            F.col("fridge_temp_avg_c"),
            F.col("ups_load_avg_pct"),
            F.col("ups_battery_avg_pct"),
            F.col("ups_on_battery_reading_count"),
        )
    )
    return aggregates.select(
        F.col("location_id").cast("string").alias("key"),
        value.cast("string").alias("value"),
    )


def reading_payload_schema() -> Any:
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    data_schema = StructType(
        [
            StructField("temp_c", DoubleType(), True),
            StructField("humidity_pct", DoubleType(), True),
            StructField("positive_pressure", BooleanType(), True),
            StructField("door_open", BooleanType(), True),
            StructField("load_pct", DoubleType(), True),
            StructField("battery_pct", DoubleType(), True),
            StructField("on_battery", BooleanType(), True),
        ]
    )
    return StructType(
        [
            StructField("device_id", StringType(), False),
            StructField("device_type", StringType(), False),
            StructField("location_id", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("event_id", StringType(), False),
            StructField("delivery_id", StringType(), False),
            StructField("data", data_schema, False),
        ]
    )


def parse_kafka_readings(kafka_messages: Any) -> Any:
    from pyspark.sql import functions as F

    parsed = kafka_messages.select(
        F.from_json(
            F.col("value").cast("string"),
            reading_payload_schema(),
            {"mode": "FAILFAST"},
        ).alias("reading")
    )
    return parsed.select(
        F.col("reading.event_id").alias("event_id"),
        F.col("reading.device_id").alias("device_id"),
        F.col("reading.device_type").alias("device_type"),
        F.col("reading.location_id").alias("location_id"),
        F.to_timestamp(F.col("reading.timestamp")).alias("event_time"),
        F.col("reading.data.temp_c").alias("temp_c"),
        F.col("reading.data.load_pct").alias("load_pct"),
        F.col("reading.data.battery_pct").alias("battery_pct"),
        F.col("reading.data.on_battery").alias("on_battery"),
    )


class AlertDeviceTracker:
    def __init__(self, state_file: str | Path | None = None) -> None:
        self.state_file = Path(state_file) if state_file is not None else None
        self.active_device_ids: set[str] = set()
        self.last_event_times: dict[str, datetime] = {}
        if self.state_file is not None and self.state_file.exists():
            saved_state = json.loads(self.state_file.read_text(encoding="utf-8"))
            if not isinstance(saved_state, dict):
                raise ValueError("Alert state file must contain a JSON object")
            active_ids = saved_state.get("active_device_ids")
            if not isinstance(active_ids, list) or not all(
                isinstance(device_id, str) for device_id in active_ids
            ):
                raise ValueError("Alert state file has invalid active_device_ids")
            self.active_device_ids = set(active_ids)
            saved_event_times = saved_state.get("last_event_times", {})
            if not isinstance(saved_event_times, dict):
                raise ValueError("Alert state file has invalid last_event_times")
            self.last_event_times = {
                device_id: _event_datetime(event_time)
                for device_id, event_time in saved_event_times.items()
            }

    def apply_batch(self, events: Iterable[dict[str, Any]]) -> dict[str, Any] | None:
        unique_events: dict[str, dict[str, Any]] = {}
        for event in events:
            for field in ("event_id", "device_id", "timestamp", "active"):
                if field not in event:
                    raise ValueError(f"Alert event is missing {field}")
            if not isinstance(event["active"], bool):
                raise ValueError("Alert event active must be a boolean")
            if (
                not isinstance(event["event_id"], str)
                or not event["event_id"]
                or not isinstance(event["device_id"], str)
                or not event["device_id"]
            ):
                raise ValueError("Alert event IDs must be non-empty strings")
            unique_events.setdefault(event["event_id"], event)

        if not unique_events:
            return None

        ordered_events = sorted(
            unique_events.values(),
            key=lambda event: _event_datetime(event["timestamp"]),
        )
        applied_events = []
        for event in ordered_events:
            event_time = _event_datetime(event["timestamp"])
            previous_event_time = self.last_event_times.get(event["device_id"])
            if previous_event_time is not None and event_time < previous_event_time:
                continue

            if event["active"]:
                self.active_device_ids.add(event["device_id"])
            else:
                self.active_device_ids.discard(event["device_id"])
            self.last_event_times[event["device_id"]] = event_time
            applied_events.append(event_time)

        if applied_events and self.state_file is not None:
            self._save_state()

        return {
            "record_type": "alert_device_kpi",
            "as_of": max(self.last_event_times.values()).isoformat(),
            "active_device_count": len(self.active_device_ids),
            "active_device_ids": sorted(self.active_device_ids),
        }

    def _save_state(self) -> None:
        assert self.state_file is not None
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary_file = self.state_file.with_suffix(
            self.state_file.suffix + ".tmp"
        )
        temporary_file.write_text(
            json.dumps(
                {
                    "active_device_ids": sorted(self.active_device_ids),
                    "last_event_times": {
                        device_id: event_time.isoformat()
                        for device_id, event_time in self.last_event_times.items()
                    },
                },
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        os.replace(temporary_file, self.state_file)


def _event_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("Alert event timestamp must be ISO 8601") from exc
    else:
        raise ValueError("Alert event timestamp must be a string or datetime")

    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def alert_payload_schema() -> Any:
    from pyspark.sql.types import BooleanType, StringType, StructField, StructType

    return StructType(
        [
            StructField("device_id", StringType(), False),
            StructField("location_id", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("event_id", StringType(), False),
            StructField("active", BooleanType(), False),
        ]
    )


def parse_kafka_alerts(kafka_messages: Any) -> Any:
    from pyspark.sql import functions as F

    parsed = kafka_messages.select(
        F.from_json(
            F.col("value").cast("string"),
            alert_payload_schema(),
            {"mode": "FAILFAST"},
        ).alias("alert")
    )
    return parsed.select(
        F.col("alert.device_id").alias("device_id"),
        F.col("alert.location_id").alias("location_id"),
        F.to_timestamp(F.col("alert.timestamp")).alias("event_time"),
        F.col("alert.event_id").alias("event_id"),
        F.col("alert.active").alias("active"),
    )


def publish_alert_kpi_batch(
    batch: Any,
    _batch_id: int,
    tracker: AlertDeviceTracker,
    producer: Any,
    output_topic: str,
) -> None:
    events = []
    for row in batch.collect():
        event = row.asDict()
        event["timestamp"] = event.pop("event_time").isoformat()
        events.append(event)

    kpi = tracker.apply_batch(events)
    if kpi is None:
        return

    producer.send(
        output_topic,
        key=b"active-device-count",
        value=json.dumps(kpi, separators=(",", ":")).encode("utf-8"),
    ).get(timeout=10)


def publish_fridge_excursion_batch(
    batch: Any,
    _batch_id: int,
    detector: FridgeExcursionDetector,
    producer: Any,
    output_topic: str,
) -> None:
    readings = [row.asDict() for row in batch.collect()]
    if any(reading.get("event_time") is None for reading in readings):
        raise ValueError("Fridge reading event_time could not be parsed")
    readings.sort(
        key=lambda reading: (
            reading["event_time"],
            reading["device_id"],
            reading["event_id"],
        )
    )

    for reading in readings:
        for alert in detector.process_reading(reading):
            producer.send(
                output_topic,
                key=alert["device_id"].encode("utf-8"),
                value=json.dumps(alert, separators=(",", ":")).encode("utf-8"),
            ).get(timeout=10)
    detector.save_state()


def create_spark_session(master: str, app_name: str) -> Any:
    from pyspark.sql import SparkSession
    import pyspark

    kafka_connector = (
        "org.apache.spark:spark-sql-kafka-0-10_2.12:"
        f"{pyspark.__version__}"
    )
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.jars.packages", kafka_connector)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def start_streaming_pipeline(
    spark: Any,
    producer: Any,
    kafka_bootstrap_servers: str,
    checkpoint_dir: str | Path,
    alert_state_file: str | Path,
    readings_topic: str = "hospital.readings",
    alerts_topic: str = "hospital.alerts",
    aggregates_topic: str = "hospital.aggregates",
    alert_kpi_topic: str = "hospital.alert_device_kpi",
    excursion_state_file: str | Path = "checkpoints/fridge-excursion-state.json",
) -> list[Any]:
    checkpoint_path = Path(checkpoint_dir)
    queries = []

    readings_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", readings_topic)
        .option("startingOffsets", "latest")
        .load()
    )
    readings = parse_kafka_readings(readings_kafka)

    for window_minutes in (1, 15):
        aggregates = build_windowed_aggregates(readings, window_minutes)
        kafka_rows = aggregate_rows_for_kafka(aggregates, window_minutes)
        query = (
            kafka_rows.writeStream.outputMode("update")
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
            .option("topic", aggregates_topic)
            .option(
                "checkpointLocation",
                str(checkpoint_path / f"aggregates-{window_minutes}m"),
            )
            .start()
        )
        queries.append(query)

    fridge_readings_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", readings_topic)
        .option("startingOffsets", "latest")
        .load()
    )
    fridge_readings = (
        parse_kafka_readings(fridge_readings_kafka)
        .filter("device_type = 'medicine_fridge'")
        .withWatermark("event_time", "30 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    excursion_detector = FridgeExcursionDetector(excursion_state_file)
    excursion_query = (
        fridge_readings.writeStream.outputMode("append")
        .foreachBatch(
            lambda batch, batch_id: publish_fridge_excursion_batch(
                batch,
                batch_id,
                excursion_detector,
                producer,
                alerts_topic,
            )
        )
        .option(
            "checkpointLocation",
            str(checkpoint_path / "fridge-excursion-alerts"),
        )
        .trigger(processingTime="1 second")
        .start()
    )
    queries.append(excursion_query)

    alerts_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", alerts_topic)
        .option("startingOffsets", "latest")
        .load()
    )
    alert_events = (
        parse_kafka_alerts(alerts_kafka)
        .withWatermark("event_time", "30 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )
    tracker = AlertDeviceTracker(alert_state_file)
    alert_query = (
        alert_events.writeStream.outputMode("append")
        .foreachBatch(
            lambda batch, batch_id: publish_alert_kpi_batch(
                batch,
                batch_id,
                tracker,
                producer,
                alert_kpi_topic,
            )
        )
        .option(
            "checkpointLocation",
            str(checkpoint_path / "alert-device-kpi"),
        )
        .start()
    )
    queries.append(alert_query)
    return queries


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Aggregate hospital telemetry with Spark Structured Streaming"
    )
    parser.add_argument("--kafka-bootstrap-servers", default="localhost:9092")
    parser.add_argument("--spark-master", default="local[*]")
    parser.add_argument("--readings-topic", default="hospital.readings")
    parser.add_argument("--alerts-topic", default="hospital.alerts")
    parser.add_argument("--aggregates-topic", default="hospital.aggregates")
    parser.add_argument(
        "--alert-kpi-topic",
        default="hospital.alert_device_kpi",
    )
    parser.add_argument("--checkpoint-dir", default="checkpoints")
    parser.add_argument(
        "--alert-state-file",
        default="checkpoints/alert-device-state.json",
    )
    parser.add_argument(
        "--excursion-state-file",
        default="checkpoints/fridge-excursion-state.json",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    from kafka import KafkaProducer

    spark = create_spark_session(args.spark_master, "hospital-streaming")
    producer = None
    queries = []
    try:
        producer = KafkaProducer(
            bootstrap_servers=args.kafka_bootstrap_servers.split(","),
            acks="all",
            retries=5,
        )
        queries = start_streaming_pipeline(
            spark=spark,
            producer=producer,
            kafka_bootstrap_servers=args.kafka_bootstrap_servers,
            checkpoint_dir=args.checkpoint_dir,
            alert_state_file=args.alert_state_file,
            readings_topic=args.readings_topic,
            alerts_topic=args.alerts_topic,
            aggregates_topic=args.aggregates_topic,
            alert_kpi_topic=args.alert_kpi_topic,
            excursion_state_file=args.excursion_state_file,
        )
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            query.stop()
        if producer is not None:
            producer.flush()
            producer.close()
        spark.stop()


if __name__ == "__main__":
    main()
