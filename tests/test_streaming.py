import importlib.util
import shutil
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.streaming import (
    AlertDeviceTracker,
    aggregate_rows_for_kafka,
    build_windowed_aggregates,
    parse_kafka_alerts,
    parse_kafka_readings,
    publish_fridge_excursion_batch,
    publish_alert_kpi_batch,
)
from src.excursions import FridgeExcursionDetector


class AlertDeviceTrackerTest(unittest.TestCase):
    def test_counts_distinct_active_devices_and_applies_recovery(self):
        tracker = AlertDeviceTracker()
        events = [
            {
                "event_id": "fridge-warning",
                "device_id": "FRIDGE-001",
                "timestamp": "2026-12-04T10:00:00+00:00",
                "active": True,
            },
            {
                "event_id": "fridge-critical",
                "device_id": "FRIDGE-001",
                "timestamp": "2026-12-04T10:30:01+00:00",
                "active": True,
            },
            {
                "event_id": "fridge-critical",
                "device_id": "FRIDGE-001",
                "timestamp": "2026-12-04T10:30:01+00:00",
                "active": True,
            },
            {
                "event_id": "ups-warning",
                "device_id": "UPS-001",
                "timestamp": "2026-12-04T10:31:00+00:00",
                "active": True,
            },
            {
                "event_id": "fridge-recovered",
                "device_id": "FRIDGE-001",
                "timestamp": "2026-12-04T10:32:00+00:00",
                "active": False,
            },
        ]

        kpi = tracker.apply_batch(events)

        self.assertEqual(kpi["active_device_count"], 1)
        self.assertEqual(kpi["active_device_ids"], ["UPS-001"])

    def test_ignores_stale_alert_update_after_a_newer_recovery(self):
        tracker = AlertDeviceTracker()
        tracker.apply_batch(
            [
                {
                    "event_id": "fridge-recovered",
                    "device_id": "FRIDGE-001",
                    "timestamp": "2026-12-04T10:05:00+00:00",
                    "active": False,
                }
            ]
        )

        kpi = tracker.apply_batch(
            [
                {
                    "event_id": "late-fridge-warning",
                    "device_id": "FRIDGE-001",
                    "timestamp": "2026-12-04T10:02:00+00:00",
                    "active": True,
                }
            ]
        )

        self.assertEqual(kpi["active_device_count"], 0)
        self.assertEqual(kpi["active_device_ids"], [])

    def test_active_device_state_survives_tracker_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "alert-state.json"
            tracker = AlertDeviceTracker(state_file)
            tracker.apply_batch(
                [
                    {
                        "event_id": "fridge-warning",
                        "device_id": "FRIDGE-001",
                        "timestamp": "2026-12-04T10:00:00+00:00",
                        "active": True,
                    }
                ]
            )

            restarted_tracker = AlertDeviceTracker(state_file)
            kpi = restarted_tracker.apply_batch(
                [
                    {
                        "event_id": "ups-warning",
                        "device_id": "UPS-001",
                        "timestamp": "2026-12-04T10:01:00+00:00",
                        "active": True,
                    }
                ]
            )

        self.assertEqual(kpi["active_device_count"], 2)
        self.assertEqual(kpi["active_device_ids"], ["FRIDGE-001", "UPS-001"])

    def test_publishes_kpi_as_a_persisted_kafka_record(self):
        class FakeFuture:
            def get(self, timeout=None):
                return None

        class FakeProducer:
            def __init__(self):
                self.records = []

            def send(self, topic, key, value):
                self.records.append((topic, key, value))
                return FakeFuture()

        class FakeRow:
            def asDict(self):
                return {
                    "device_id": "FRIDGE-001",
                    "location_id": "PHARMACY-F1",
                    "event_time": datetime(2026, 12, 4, 10, 0),
                    "event_id": "fridge-warning",
                    "active": True,
                }

        class FakeBatch:
            def collect(self):
                return [FakeRow()]

        producer = FakeProducer()
        publish_alert_kpi_batch(
            FakeBatch(),
            1,
            AlertDeviceTracker(),
            producer,
            "hospital.alert_device_kpi",
        )

        topic, key, value = producer.records[0]
        import json

        kpi = json.loads(value)
        self.assertEqual(topic, "hospital.alert_device_kpi")
        self.assertEqual(key, b"active-device-count")
        self.assertEqual(kpi["active_device_count"], 1)
        self.assertEqual(kpi["active_device_ids"], ["FRIDGE-001"])


class FridgeExcursionKafkaPublishingTest(unittest.TestCase):
    def test_publishes_warning_to_alerts_topic_using_kpi_compatible_contract(self):
        class FakeFuture:
            def get(self, timeout=None):
                return None

        class FakeProducer:
            def __init__(self):
                self.records = []

            def send(self, topic, key, value):
                self.records.append((topic, key, value))
                return FakeFuture()

        class FakeRow:
            def __init__(self, values):
                self.values = values

            def asDict(self):
                return self.values

        class FakeBatch:
            def collect(self):
                return [
                    FakeRow(
                        {
                            "device_id": "FRIDGE-001",
                            "device_type": "medicine_fridge",
                            "location_id": "PHARMACY-F1",
                            "event_time": datetime(2026, 12, 4, 10, 0),
                            "event_id": "reading-start",
                            "temp_c": 1.5,
                        }
                    ),
                    FakeRow(
                        {
                            "device_id": "FRIDGE-001",
                            "device_type": "medicine_fridge",
                            "location_id": "PHARMACY-F1",
                            "event_time": datetime(2026, 12, 4, 10, 5),
                            "event_id": "reading-at-five",
                            "temp_c": 1.5,
                        }
                    ),
                    FakeRow(
                        {
                            "device_id": "FRIDGE-001",
                            "device_type": "medicine_fridge",
                            "location_id": "PHARMACY-F1",
                            "event_time": datetime(2026, 12, 4, 10, 5, 1),
                            "event_id": "reading-warning",
                            "temp_c": 1.5,
                        }
                    ),
                ]

        producer = FakeProducer()
        publish_fridge_excursion_batch(
            FakeBatch(),
            1,
            FridgeExcursionDetector(),
            producer,
            "hospital.alerts",
        )

        import json

        topic, key, value = producer.records[0]
        alert = json.loads(value)
        self.assertEqual(topic, "hospital.alerts")
        self.assertEqual(key, b"FRIDGE-001")
        self.assertEqual(alert["device_id"], "FRIDGE-001")
        self.assertEqual(alert["location_id"], "PHARMACY-F1")
        self.assertEqual(alert["severity"], "warning")
        self.assertTrue(alert["active"])
        self.assertEqual(alert["episode_duration_seconds"], 301.0)
        self.assertTrue(alert["event_id"])


HAS_PYSPARK = (
    importlib.util.find_spec("pyspark") is not None
    and shutil.which("java") is not None
)


@unittest.skipUnless(HAS_PYSPARK, "PySpark and Java are required")
class WindowedAggregationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("hospital-streaming-tests")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        from pyspark.sql.types import (
            BooleanType,
            DoubleType,
            StringType,
            StructField,
            StructType,
            TimestampType,
        )

        schema = StructType(
            [
                StructField("event_id", StringType(), False),
                StructField("device_id", StringType(), False),
                StructField("device_type", StringType(), False),
                StructField("location_id", StringType(), False),
                StructField("event_time", TimestampType(), False),
                StructField("temp_c", DoubleType(), True),
                StructField("load_pct", DoubleType(), True),
                StructField("battery_pct", DoubleType(), True),
                StructField("on_battery", BooleanType(), True),
            ]
        )
        self.readings = self.spark.createDataFrame(
            [
                (
                    "room-reading",
                    "ROOM-001",
                    "room",
                    "ICU-A",
                    datetime(2026, 12, 4, 10, 0, 10),
                    22.0,
                    None,
                    None,
                    None,
                ),
                (
                    "room-reading",
                    "ROOM-001",
                    "room",
                    "ICU-A",
                    datetime(2026, 12, 4, 10, 0, 12),
                    22.0,
                    None,
                    None,
                    None,
                ),
                (
                    "fridge-reading",
                    "FRIDGE-001",
                    "medicine_fridge",
                    "ICU-A",
                    datetime(2026, 12, 4, 10, 0, 30),
                    4.0,
                    None,
                    None,
                    None,
                ),
                (
                    "ups-reading",
                    "UPS-001",
                    "ups",
                    "ICU-A",
                    datetime(2026, 12, 4, 10, 0, 45),
                    None,
                    60.0,
                    90.0,
                    False,
                ),
                (
                    "room-reading-later",
                    "ROOM-001",
                    "room",
                    "ICU-A",
                    datetime(2026, 12, 4, 10, 14, 10),
                    20.0,
                    None,
                    None,
                    None,
                ),
            ],
            schema,
        )

    def test_one_minute_window_deduplicates_logical_readings(self):
        results = build_windowed_aggregates(self.readings, window_minutes=1).collect()

        first_window = next(
            row for row in results if row.window.start.minute == 0
        )
        self.assertEqual(first_window.location_id, "ICU-A")
        self.assertEqual(first_window.reading_count, 3)
        self.assertAlmostEqual(first_window.room_temp_avg_c, 22.0)
        self.assertAlmostEqual(first_window.fridge_temp_avg_c, 4.0)
        self.assertAlmostEqual(first_window.ups_load_avg_pct, 60.0)
        self.assertAlmostEqual(first_window.ups_battery_avg_pct, 90.0)

    def test_fifteen_minute_window_combines_readings_in_same_location(self):
        results = build_windowed_aggregates(
            self.readings,
            window_minutes=15,
        ).collect()

        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].reading_count, 4)
        self.assertAlmostEqual(results[0].room_temp_avg_c, 21.0)

    def test_kafka_reading_parser_preserves_logical_and_device_identity(self):
        from pyspark.sql.types import BinaryType, StructField, StructType

        payload = (
            b'{"device_id":"FRIDGE-001","device_type":"medicine_fridge",'
            b'"location_id":"PHARMACY-F1",'
            b'"timestamp":"2026-12-04T10:00:00+00:00",'
            b'"event_id":"reading-1","delivery_id":"delivery-1",'
            b'"data":{"temp_c":4.0}}'
        )
        kafka_messages = self.spark.createDataFrame(
            [(payload,)],
            StructType([StructField("value", BinaryType(), False)]),
        )

        reading = parse_kafka_readings(kafka_messages).first()

        self.assertEqual(reading.event_id, "reading-1")
        self.assertEqual(reading.device_id, "FRIDGE-001")
        self.assertEqual(reading.location_id, "PHARMACY-F1")
        self.assertEqual(reading.temp_c, 4.0)

    def test_cold_chain_alert_payload_is_accepted_by_kpi_stream(self):
        import json
        from pyspark.sql.types import BinaryType, StructField, StructType

        payload = json.dumps(
            {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "timestamp": "2026-12-04T10:05:01+00:00",
                "event_id": "excursion-warning-id",
                "active": True,
                "severity": "warning",
                "episode_id": "excursion-episode-id",
                "episode_duration_seconds": 301.0,
            }
        ).encode("utf-8")
        kafka_messages = self.spark.createDataFrame(
            [(payload,)],
            StructType([StructField("value", BinaryType(), False)]),
        )

        alert = parse_kafka_alerts(kafka_messages).first()

        self.assertEqual(alert.device_id, "FRIDGE-001")
        self.assertEqual(alert.location_id, "PHARMACY-F1")
        self.assertEqual(alert.event_id, "excursion-warning-id")
        self.assertTrue(alert.active)

    def test_aggregate_output_is_serialized_for_dashboard_topic(self):
        import json

        aggregate = build_windowed_aggregates(
            self.readings,
            window_minutes=1,
        )
        record = aggregate_rows_for_kafka(aggregate, 1).first()
        payload = json.loads(record.value)

        self.assertEqual(record.key, "ICU-A")
        self.assertEqual(payload["record_type"], "window_aggregate")
        self.assertEqual(payload["window_minutes"], 1)
        self.assertEqual(payload["location_id"], "ICU-A")

    def test_structured_stream_aggregation_keeps_streaming_mode(self):
        from pyspark.sql import functions as F

        rate_stream = self.spark.readStream.format("rate").option(
            "rowsPerSecond",
            1,
        ).load()
        readings = rate_stream.select(
            F.col("value").cast("string").alias("event_id"),
            F.lit("ROOM-001").alias("device_id"),
            F.lit("room").alias("device_type"),
            F.lit("ICU-A").alias("location_id"),
            F.col("timestamp").alias("event_time"),
            F.lit(22.0).alias("temp_c"),
            F.lit(None).cast("double").alias("load_pct"),
            F.lit(None).cast("double").alias("battery_pct"),
            F.lit(None).cast("boolean").alias("on_battery"),
        )

        aggregates = build_windowed_aggregates(readings, window_minutes=1)
        kafka_records = aggregate_rows_for_kafka(aggregates, 1)

        self.assertTrue(aggregates.isStreaming)
        self.assertTrue(kafka_records.isStreaming)


if __name__ == "__main__":
    unittest.main()
