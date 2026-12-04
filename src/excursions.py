"""Cold-chain excursion detection for medicine-fridge readings."""

from __future__ import annotations

import json
import math
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


_COMPLIANCE_MIN_C = 2.0
_COMPLIANCE_MAX_C = 8.0
_PLAUSIBLE_MIN_C = -20.0
_PLAUSIBLE_MAX_C = 20.0
_WARNING_AFTER = timedelta(minutes=5)
_CRITICAL_AFTER = timedelta(minutes=30)
_MAX_OBSERVATION_GAP = timedelta(minutes=5)


@dataclass
class _Episode:
    episode_id: str
    location_id: str
    started_at: datetime
    last_observed_at: datetime
    observed_duration_seconds: float = 0.0
    warning_emitted: bool = False
    critical_emitted: bool = False


class FridgeExcursionDetector:
    def __init__(self, state_file: str | Path | None = None) -> None:
        self.state_file = Path(state_file) if state_file is not None else None
        self._episodes: dict[str, _Episode] = {}
        self._last_valid_reading_at: dict[str, datetime] = {}
        if self.state_file is not None and self.state_file.exists():
            self._load_state()

    def process_reading(self, reading: dict[str, Any]) -> list[dict[str, Any]]:
        device_id = reading.get("device_id")
        location_id = reading.get("location_id")
        source_event_id = reading.get("event_id")
        event_time = _event_datetime(reading.get("event_time"))
        temperature = reading.get("temp_c")

        if not isinstance(device_id, str) or not device_id:
            raise ValueError("Reading device_id must be a non-empty string")
        if not isinstance(location_id, str) or not location_id:
            raise ValueError("Reading location_id must be a non-empty string")
        if not isinstance(source_event_id, str) or not source_event_id:
            raise ValueError("Reading event_id must be a non-empty string")
        if (
            isinstance(temperature, bool)
            or not isinstance(temperature, (int, float))
            or not math.isfinite(temperature)
            or not _PLAUSIBLE_MIN_C <= temperature <= _PLAUSIBLE_MAX_C
        ):
            return []

        previous_reading_at = self._last_valid_reading_at.get(device_id)
        if previous_reading_at is not None and event_time < previous_reading_at:
            return []
        self._last_valid_reading_at[device_id] = event_time

        episode = self._episodes.get(device_id)
        if episode is None:
            if _is_compliant(temperature):
                return []
            episode = _Episode(
                episode_id=_episode_id(device_id, source_event_id),
                location_id=location_id,
                started_at=event_time,
                last_observed_at=event_time,
            )
            self._episodes[device_id] = episode
            return []

        observation_gap = event_time - episode.last_observed_at
        if observation_gap <= _MAX_OBSERVATION_GAP:
            episode.observed_duration_seconds += observation_gap.total_seconds()
        episode.last_observed_at = event_time

        alerts = self._threshold_alerts(
            episode,
            device_id,
            source_event_id,
            event_time,
            temperature,
        )
        if _is_compliant(temperature):
            alerts.append(
                self._build_alert(
                    episode,
                    device_id,
                    source_event_id,
                    event_time,
                    temperature,
                    severity="recovery",
                    active=False,
                )
            )
            del self._episodes[device_id]
        return alerts

    def save_state(self) -> None:
        if self.state_file is None:
            return

        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        temporary_file = self.state_file.with_suffix(
            self.state_file.suffix + ".tmp"
        )
        temporary_file.write_text(
            json.dumps(
                {
                    "last_valid_reading_at": {
                        device_id: event_time.isoformat()
                        for device_id, event_time in self._last_valid_reading_at.items()
                    },
                    "episodes": {
                        device_id: {
                            "episode_id": episode.episode_id,
                            "location_id": episode.location_id,
                            "started_at": episode.started_at.isoformat(),
                            "last_observed_at": episode.last_observed_at.isoformat(),
                            "observed_duration_seconds": (
                                episode.observed_duration_seconds
                            ),
                            "warning_emitted": episode.warning_emitted,
                            "critical_emitted": episode.critical_emitted,
                        }
                        for device_id, episode in self._episodes.items()
                    },
                },
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        os.replace(temporary_file, self.state_file)

    def _load_state(self) -> None:
        assert self.state_file is not None
        state = json.loads(self.state_file.read_text(encoding="utf-8"))
        if not isinstance(state, dict):
            raise ValueError("Excursion state file must contain a JSON object")

        last_valid_reading_at = state.get("last_valid_reading_at", {})
        episodes = state.get("episodes", {})
        if not isinstance(last_valid_reading_at, dict):
            raise ValueError("Excursion state has invalid last_valid_reading_at")
        if not isinstance(episodes, dict):
            raise ValueError("Excursion state has invalid episodes")

        self._last_valid_reading_at = {
            device_id: _event_datetime(event_time)
            for device_id, event_time in last_valid_reading_at.items()
            if isinstance(device_id, str)
        }
        if len(self._last_valid_reading_at) != len(last_valid_reading_at):
            raise ValueError("Excursion state has invalid device IDs")

        for device_id, value in episodes.items():
            if not isinstance(device_id, str) or not isinstance(value, dict):
                raise ValueError("Excursion state has invalid episode")
            episode_id = value.get("episode_id")
            location_id = value.get("location_id")
            duration = value.get("observed_duration_seconds")
            warning_emitted = value.get("warning_emitted")
            critical_emitted = value.get("critical_emitted")
            if (
                not isinstance(episode_id, str)
                or not isinstance(location_id, str)
                or isinstance(duration, bool)
                or not isinstance(duration, (int, float))
                or not math.isfinite(duration)
                or duration < 0
                or not isinstance(warning_emitted, bool)
                or not isinstance(critical_emitted, bool)
            ):
                raise ValueError("Excursion state has invalid episode fields")
            self._episodes[device_id] = _Episode(
                episode_id=episode_id,
                location_id=location_id,
                started_at=_event_datetime(value.get("started_at")),
                last_observed_at=_event_datetime(value.get("last_observed_at")),
                observed_duration_seconds=float(duration),
                warning_emitted=warning_emitted,
                critical_emitted=critical_emitted,
            )

    def _threshold_alerts(
        self,
        episode: _Episode,
        device_id: str,
        source_event_id: str,
        event_time: datetime,
        temperature: float,
    ) -> list[dict[str, Any]]:
        alerts = []
        duration = timedelta(seconds=episode.observed_duration_seconds)

        if duration > _WARNING_AFTER and not episode.warning_emitted:
            alerts.append(
                self._build_alert(
                    episode,
                    device_id,
                    source_event_id,
                    event_time,
                    temperature,
                    severity="warning",
                    active=True,
                )
            )
            episode.warning_emitted = True

        if duration > _CRITICAL_AFTER and not episode.critical_emitted:
            alerts.append(
                self._build_alert(
                    episode,
                    device_id,
                    source_event_id,
                    event_time,
                    temperature,
                    severity="critical",
                    active=True,
                )
            )
            episode.critical_emitted = True

        return alerts

    def _build_alert(
        self,
        episode: _Episode,
        device_id: str,
        source_event_id: str,
        event_time: datetime,
        temperature: float,
        severity: str,
        active: bool,
    ) -> dict[str, Any]:
        event_id = str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"hospital-cold-chain:{episode.episode_id}:{severity}",
            )
        )
        return {
            "device_id": device_id,
            "location_id": episode.location_id,
            "timestamp": event_time.isoformat(),
            "event_id": event_id,
            "active": active,
            "severity": severity,
            "episode_id": episode.episode_id,
            "episode_started_at": episode.started_at.isoformat(),
            "episode_duration_seconds": round(
                episode.observed_duration_seconds,
                3,
            ),
            "temperature_c": temperature,
            "source_event_id": source_event_id,
        }


def _is_compliant(temperature: float) -> bool:
    return _COMPLIANCE_MIN_C <= temperature <= _COMPLIANCE_MAX_C


def _episode_id(device_id: str, source_event_id: str) -> str:
    return str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"hospital-cold-chain-episode:{device_id}:{source_event_id}",
        )
    )


def _event_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("Reading event_time must be ISO 8601") from exc
    else:
        raise ValueError("Reading event_time must be a string or datetime")

    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)
