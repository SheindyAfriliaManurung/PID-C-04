import random
import unittest
from datetime import datetime, timedelta, timezone

from src.backfill import FaultCounts, FaultRates, make_backfill_reading
from src.cold_chain_metrics import daily_cold_chain_metrics
from src.data_quality import quality_issues
from src.simulator import build_devices


class DataQualityTest(unittest.TestCase):
    def test_quality_rules_flag_missing_and_implausible_fridge_temperatures(self):
        device = {
            "device_type": "medicine_fridge",
            "plausibility_min_temp_c": -20.0,
            "plausibility_max_temp_c": 20.0,
        }

        missing = quality_issues({"data": {"temp_c": None, "door_open": False}}, device)
        out_of_range = quality_issues(
            {"data": {"temp_c": -40.0, "door_open": False}}, device
        )

        self.assertEqual(missing, ["missing"])
        self.assertEqual(out_of_range, ["out_of_range"])

    def test_daily_compliance_weights_observed_intervals_and_splits_large_gaps(self):
        start = datetime(2026, 12, 4, 12, tzinfo=timezone.utc)
        readings = [
            (start, 7.0),
            (start + timedelta(minutes=1), 9.0),
            (start + timedelta(minutes=2), 9.0),
            (start + timedelta(minutes=20), 7.0),
        ]

        metrics = daily_cold_chain_metrics(
            readings,
            minimum_c=2.0,
            maximum_c=8.0,
            timezone_name="UTC",
            max_gap=timedelta(minutes=5),
        )

        daily = metrics[start.date()]
        self.assertEqual(daily["observed_seconds"], 120)
        self.assertEqual(daily["compliant_seconds"], 60)
        self.assertEqual(daily["compliance_pct"], 50.0)
        self.assertEqual(daily["excursion_count"], 1)

    def test_backfill_is_deterministic_and_marks_injected_faults(self):
        fridge = next(
            device
            for device in build_devices()
            if device.device_type == "medicine_fridge"
        )
        timestamp = datetime(2026, 12, 4, tzinfo=timezone.utc)
        rates = FaultRates(
            null_temp=0.0,
            implausible_temp=1.0,
            duplicate_delivery=1.0,
        )

        first = make_backfill_reading(
            fridge,
            timestamp,
            random.Random(2026),
            rates=rates,
            counts=FaultCounts(),
            offset_minutes=0,
        )
        second = make_backfill_reading(
            fridge,
            timestamp,
            random.Random(2026),
            rates=rates,
            counts=FaultCounts(),
            offset_minutes=0,
        )

        self.assertEqual(first, second)
        self.assertEqual(len(first), 2)
        self.assertEqual(first[0]["data"]["temp_c"], -40.0)
        self.assertEqual(
            first[0]["fault_injected"],
            ["implausible_temp_c", "duplicate_delivery"],
        )
        self.assertEqual(
            first[0]["event_id"],
            first[1]["event_id"],
        )
        self.assertNotEqual(
            first[0]["delivery_id"],
            first[1]["delivery_id"],
        )


if __name__ == "__main__":
    unittest.main()
