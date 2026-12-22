"""Pure transform + validation logic — the core of the ETL.

No AWS imports here on purpose: this is where the real work happens, and keeping it
side-effect-free makes it unit-testable and identical whether it runs in Lambda or in the
local simulator.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict

VALID_EVENT_TYPES = {"page_view", "click", "add_to_cart", "purchase", "search"}


class ValidationError(Exception):
    """Raised when a raw event cannot be turned into a valid record."""


@dataclass(frozen=True)
class CleanEvent:
    event_id: str
    event_type: str
    user_id: str
    ts: datetime
    url: str
    properties: Dict[str, Any]

    def to_record(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "user_id": self.user_id,
            "event_timestamp": self.ts.isoformat(),
            "event_date": self.ts.strftime("%Y-%m-%d"),
            "event_hour": self.ts.strftime("%H"),
            "url": self.url,
            "properties": self.properties,
        }


def _parse_ts(raw: Any) -> datetime:
    try:
        if isinstance(raw, (int, float)):
            return datetime.fromtimestamp(raw, tz=timezone.utc)
        if isinstance(raw, str):
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc)
    except (ValueError, OverflowError, OSError) as exc:
        raise ValidationError(f"unparseable timestamp: {raw!r}") from exc
    raise ValidationError(f"unparseable timestamp: {raw!r}")


def transform(raw: Dict[str, Any]) -> CleanEvent:
    """Validate + normalize a raw clickstream event into a CleanEvent.

    Raises ValidationError on anything malformed so the caller can route it to the DLQ
    instead of writing garbage to the lake.
    """
    if not isinstance(raw, dict):
        raise ValidationError("event is not an object")

    for required in ("event_id", "event_type", "user_id", "timestamp"):
        if not raw.get(required):
            raise ValidationError(f"missing required field: {required}")

    event_type = str(raw["event_type"]).lower()
    if event_type not in VALID_EVENT_TYPES:
        raise ValidationError(f"unknown event_type: {event_type}")

    ts = _parse_ts(raw["timestamp"])

    properties = raw.get("properties") or {}
    if not isinstance(properties, dict):
        raise ValidationError("properties is not an object")

    return CleanEvent(
        event_id=str(raw["event_id"]),
        event_type=event_type,
        user_id=str(raw["user_id"]),
        ts=ts,
        url=str(raw.get("url", "")),
        properties=dict(properties),
    )
