import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.excursions import FridgeExcursionDetector


class FridgeExcursionDetectorTest(unittest.TestCase):
    def test_warning_starts_only_after_more_than_five_observed_minutes(self):
        detector = FridgeExcursionDetector()
        start = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

        def reading(offset: timedelta, event_id: str) -> dict:
            return {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "event_id": event_id,
                "event_time": start + offset,
                "temp_c": 1.5,
            }

        self.assertEqual(
            detector.process_reading(reading(timedelta(0), "reading-0")),
            [],
        )
        self.assertEqual(
            detector.process_reading(
                reading(timedelta(minutes=5), "reading-5")
            ),
            [],
        )

        alerts = detector.process_reading(
            reading(timedelta(minutes=5, seconds=1), "reading-5m1s")
        )

        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["severity"], "warning")
        self.assertEqual(alerts[0]["active"], True)
        self.assertEqual(alerts[0]["episode_duration_seconds"], 301.0)

    def test_critical_escalates_once_after_more_than_thirty_observed_minutes(self):
        detector = FridgeExcursionDetector()
        start = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

        def reading(minutes: int, seconds: int, event_id: str) -> dict:
            return {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "event_id": event_id,
                "event_time": start + timedelta(minutes=minutes, seconds=seconds),
                "temp_c": 9.5,
            }

        self.assertEqual(detector.process_reading(reading(0, 0, "reading-0")), [])
        self.assertEqual(detector.process_reading(reading(5, 0, "reading-5")), [])
        warning = detector.process_reading(reading(5, 1, "reading-5m1s"))
        self.assertEqual([alert["severity"] for alert in warning], ["warning"])

        for minutes in (10, 15, 20, 25):
            self.assertEqual(
                detector.process_reading(
                    reading(minutes, 1, f"reading-{minutes}")
                ),
                [],
            )

        self.assertEqual(
            detector.process_reading(reading(30, 0, "reading-exactly-30")),
            [],
        )
        critical = detector.process_reading(reading(30, 1, "reading-30"))
        self.assertEqual([alert["severity"] for alert in critical], ["critical"])
        self.assertEqual(
            detector.process_reading(reading(30, 2, "reading-30-plus")),
            [],
        )

    def test_compliance_boundaries_are_inclusive_and_record_recovery(self):
        detector = FridgeExcursionDetector()
        start = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

        def reading(minutes: int, temperature: float, event_id: str) -> dict:
            return {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "event_id": event_id,
                "event_time": start + timedelta(minutes=minutes),
                "temp_c": temperature,
            }

        self.assertEqual(detector.process_reading(reading(0, 2.0, "at-2")), [])
        self.assertEqual(detector.process_reading(reading(1, 8.0, "at-8")), [])

        self.assertEqual(
            detector.process_reading(reading(2, 1.99, "below-2")),
            [],
        )
        low_recovery = detector.process_reading(reading(3, 2.0, "recover-at-2"))
        self.assertEqual([alert["severity"] for alert in low_recovery], ["recovery"])
        self.assertFalse(low_recovery[0]["active"])

        self.assertEqual(
            detector.process_reading(reading(4, 8.01, "above-8")),
            [],
        )
        high_recovery = detector.process_reading(reading(5, 8.0, "recover-at-8"))
        self.assertEqual(
            [alert["severity"] for alert in high_recovery],
            ["recovery"],
        )
        self.assertFalse(high_recovery[0]["active"])

    def test_threshold_crossed_on_valid_recovery_emits_warning_before_recovery(self):
        detector = FridgeExcursionDetector()
        start = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

        def reading(minutes: int, seconds: int, temperature: float, event_id: str) -> dict:
            return {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "event_id": event_id,
                "event_time": start + timedelta(minutes=minutes, seconds=seconds),
                "temp_c": temperature,
            }

        detector.process_reading(reading(0, 0, 1.5, "reading-start"))
        detector.process_reading(reading(5, 0, 1.5, "reading-five"))

        alerts = detector.process_reading(reading(5, 1, 4.0, "reading-recovery"))

        self.assertEqual(
            [alert["severity"] for alert in alerts],
            ["warning", "recovery"],
        )
        self.assertEqual([alert["active"] for alert in alerts], [True, False])
        self.assertEqual(
            [alert["episode_duration_seconds"] for alert in alerts],
            [301.0, 301.0],
        )

    def test_long_observation_gap_does_not_count_as_excursion_duration(self):
        detector = FridgeExcursionDetector()
        start = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

        def reading(minutes: int, seconds: int, event_id: str) -> dict:
            return {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "event_id": event_id,
                "event_time": start + timedelta(minutes=minutes, seconds=seconds),
                "temp_c": 1.5,
            }

        detector.process_reading(reading(0, 0, "reading-0"))
        detector.process_reading(reading(4, 0, "reading-4"))
        self.assertEqual(detector.process_reading(reading(10, 1, "reading-10")), [])

        alerts = detector.process_reading(reading(11, 2, "reading-11"))
        self.assertEqual([alert["severity"] for alert in alerts], ["warning"])
        self.assertEqual(alerts[0]["episode_duration_seconds"], 301.0)

    def test_valid_reading_after_long_gap_recovers_without_counting_gap(self):
        detector = FridgeExcursionDetector()
        start = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

        def reading(minutes: int, seconds: int, temperature: float, event_id: str) -> dict:
            return {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "event_id": event_id,
                "event_time": start + timedelta(minutes=minutes, seconds=seconds),
                "temp_c": temperature,
            }

        detector.process_reading(reading(0, 0, 1.5, "reading-0"))
        detector.process_reading(reading(4, 0, 1.5, "reading-4"))

        alerts = detector.process_reading(reading(10, 1, 4.0, "recovery"))
        self.assertEqual([alert["severity"] for alert in alerts], ["recovery"])
        self.assertFalse(alerts[0]["active"])
        self.assertEqual(alerts[0]["episode_duration_seconds"], 240.0)

    def test_implausible_temperature_is_ignored_but_9_5_remains_an_excursion(self):
        detector = FridgeExcursionDetector()
        start = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

        def reading(minutes: int, seconds: int, temperature: float, event_id: str) -> dict:
            return {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "event_id": event_id,
                "event_time": start + timedelta(minutes=minutes, seconds=seconds),
                "temp_c": temperature,
            }

        self.assertEqual(
            detector.process_reading(reading(0, 0, -40.0, "fault")),
            [],
        )
        self.assertEqual(
            detector.process_reading(reading(0, 0, 9.5, "excursion-start")),
            [],
        )
        detector.process_reading(reading(4, 0, 9.5, "valid-4"))
        self.assertEqual(
            detector.process_reading(reading(5, 30, -40.0, "fault-during-episode")),
            [],
        )

        alerts = detector.process_reading(reading(6, 0, 9.5, "valid-6"))
        self.assertEqual([alert["severity"] for alert in alerts], ["warning"])
        self.assertEqual(alerts[0]["episode_duration_seconds"], 360.0)

    def test_open_episode_state_survives_detector_restart(self):
        start = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

        def reading(minutes: int, seconds: int, event_id: str) -> dict:
            return {
                "device_id": "FRIDGE-001",
                "location_id": "PHARMACY-F1",
                "event_id": event_id,
                "event_time": start + timedelta(minutes=minutes, seconds=seconds),
                "temp_c": 9.5,
            }

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "excursion-state.json"
            detector = FridgeExcursionDetector(state_file=state_file)
            detector.process_reading(reading(0, 0, "reading-0"))
            detector.process_reading(reading(4, 0, "reading-4"))
            detector.save_state()

            restarted_detector = FridgeExcursionDetector(state_file=state_file)
            alerts = restarted_detector.process_reading(
                reading(5, 1, "reading-5m1s")
            )

        self.assertEqual([alert["severity"] for alert in alerts], ["warning"])
        self.assertEqual(alerts[0]["episode_duration_seconds"], 301.0)


if __name__ == "__main__":
    unittest.main()
