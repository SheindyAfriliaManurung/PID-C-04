"""Duration-weighted daily cold-chain compliance calculations."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, time, timedelta
from typing import Any, Iterable
from zoneinfo import ZoneInfo


def daily_cold_chain_metrics(
    readings: Iterable[tuple[datetime, float]],
    *,
    minimum_c: float,
    maximum_c: float,
    timezone_name: str,
    max_gap: timedelta,
) -> dict[date, dict[str, Any]]:
    local_timezone = ZoneInfo(timezone_name)
    ordered = sorted(readings, key=lambda reading: reading[0])
    metrics: dict[date, dict[str, Any]] = defaultdict(
        lambda: {
            "reading_count": 0,
            "observed_seconds": 0.0,
            "compliant_seconds": 0.0,
            "excursion_seconds": 0.0,
            "excursion_ids": set(),
        }
    )
    excursion_ids: list[int | None] = []
    previous_outside = False
    previous_time: datetime | None = None
    episode_id = 0

    for timestamp, temperature in ordered:
        if timestamp.tzinfo is None:
            raise ValueError("Cold-chain Readings must have timezone-aware timestamps")
        local_date = timestamp.astimezone(local_timezone).date()
        metrics[local_date]["reading_count"] += 1
        outside = temperature < minimum_c or temperature > maximum_c
        gap = timestamp - previous_time if previous_time is not None else None
        if outside and (
            not previous_outside or gap is None or gap > max_gap or gap < timedelta(0)
        ):
            episode_id += 1
        if outside:
            metrics[local_date]["excursion_ids"].add(episode_id)
        excursion_ids.append(episode_id if outside else None)
        previous_outside = outside
        previous_time = timestamp

    for index, (timestamp, temperature) in enumerate(ordered[:-1]):
        next_timestamp = ordered[index + 1][0]
        interval = next_timestamp - timestamp
        if interval <= timedelta(0) or interval > max_gap:
            continue

        cursor = timestamp.astimezone(local_timezone)
        interval_end = next_timestamp.astimezone(local_timezone)
        while cursor < interval_end:
            report_date = cursor.date()
            next_day = datetime.combine(
                report_date + timedelta(days=1), time.min, tzinfo=local_timezone
            )
            piece_end = min(interval_end, next_day)
            seconds = (piece_end - cursor).total_seconds()
            day_metrics = metrics[report_date]
            day_metrics["observed_seconds"] += seconds
            if minimum_c <= temperature <= maximum_c:
                day_metrics["compliant_seconds"] += seconds
            else:
                day_metrics["excursion_seconds"] += seconds
                day_metrics["excursion_ids"].add(excursion_ids[index])
            cursor = piece_end

    result: dict[date, dict[str, Any]] = {}
    for report_date, values in metrics.items():
        observed_seconds = values["observed_seconds"]
        result[report_date] = {
            "reading_count": values["reading_count"],
            "observed_seconds": round(observed_seconds),
            "compliant_seconds": round(values["compliant_seconds"]),
            "compliance_pct": (
                round(100 * values["compliant_seconds"] / observed_seconds, 2)
                if observed_seconds
                else None
            ),
            "excursion_count": len(values["excursion_ids"]),
            "estimated_excursion_minutes": round(values["excursion_seconds"] / 60),
        }
    return result
