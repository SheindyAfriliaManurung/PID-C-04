"""Validation rules for hospital sensor Readings."""

from __future__ import annotations

import math
from typing import Any


def quality_issues(
    reading: dict[str, Any],
    device: dict[str, Any],
) -> list[str]:
    data = reading.get("data")
    if not isinstance(data, dict):
        return ["missing"]

    device_type = device["device_type"]
    if device_type == "room":
        required = ("temp_c", "humidity_pct", "positive_pressure")
        numeric_ranges = {
            "temp_c": (
                device["plausibility_min_temp_c"],
                device["plausibility_max_temp_c"],
            ),
            "humidity_pct": (0.0, 100.0),
        }
        boolean_fields = ("positive_pressure",)
    elif device_type == "medicine_fridge":
        required = ("temp_c", "door_open")
        numeric_ranges = {
            "temp_c": (
                device["plausibility_min_temp_c"],
                device["plausibility_max_temp_c"],
            )
        }
        boolean_fields = ("door_open",)
    elif device_type == "ups":
        required = ("load_pct", "battery_pct", "on_battery")
        numeric_ranges = {"load_pct": (0.0, 100.0), "battery_pct": (0.0, 100.0)}
        boolean_fields = ("on_battery",)
    else:
        return ["invalid_format"]

    issues: set[str] = set()
    if any(field not in data or data[field] is None for field in required):
        issues.add("missing")

    for field in numeric_ranges:
        value = data.get(field)
        if value is None:
            continue
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
        ):
            issues.add("invalid_format")
            continue
        minimum, maximum = numeric_ranges[field]
        if value < minimum or value > maximum:
            issues.add("out_of_range")

    for field in boolean_fields:
        value = data.get(field)
        if value is not None and not isinstance(value, bool):
            issues.add("invalid_format")

    return sorted(issues)
