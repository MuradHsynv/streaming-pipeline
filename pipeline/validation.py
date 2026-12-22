"""Event validation. Pure functions: no Kafka, no database."""
import json
import math
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import re

COURIER_ID = re.compile(r"courier-\d{3}", re.ASCII)  # ASCII digits only
MAX_SPEED = 150
# A timestamp far in the future would push the courier watermark ahead and make real events "late"
MAX_FUTURE = timedelta(minutes=5)


@dataclass(frozen=True)
class Event:
    """One valid speed reading."""
    event_id: str
    event_time: datetime
    courier_id: str
    speed_kmh: Decimal


class InvalidEvent(ValueError):
    """Raised with a human-readable reason that is stored in the dead-letter table."""


def parse_event(raw: bytes) -> Event:
    """Turn raw message bytes into an Event, or raise InvalidEvent."""
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError, AttributeError):
        raise InvalidEvent("not valid UTF-8 JSON")
    if not isinstance(data, dict):
        raise InvalidEvent("not a JSON object")

    for name in ("event_id", "event_time", "courier_id", "speed_kmh"):
        if name not in data:
            raise InvalidEvent(f"missing field: {name}")

    try:
        event_id = str(uuid.UUID(data["event_id"]))
    except (ValueError, TypeError, AttributeError):
        raise InvalidEvent("event_id is not a UUID")

    try:
        when = datetime.fromisoformat(data["event_time"])
        if when.tzinfo is None or not 2000 <= when.year <= 2100:
            raise ValueError
        when = when.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        raise InvalidEvent("event_time is not a sensible ISO-8601 timestamp with timezone")

    if when > datetime.now(timezone.utc) + MAX_FUTURE:
        raise InvalidEvent("event_time is in the future")

    courier = data["courier_id"]
    if not isinstance(courier, str) or not COURIER_ID.fullmatch(courier):
        raise InvalidEvent("courier_id has the wrong format")

    speed = data["speed_kmh"]
    # bool is a subclass of int in Python, so reject it explicitly
    if isinstance(speed, bool) or not isinstance(speed, (int, float)):
        raise InvalidEvent("speed_kmh is not a number")
    if (isinstance(speed, float) and not math.isfinite(speed)) or not 0 <= speed <= MAX_SPEED:
        raise InvalidEvent(f"speed_kmh outside 0..{MAX_SPEED}")

    return Event(event_id, when, courier, Decimal(str(speed)))
