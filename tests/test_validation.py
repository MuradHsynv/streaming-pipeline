"""Validation rules."""
import json
import uuid
from datetime import datetime, timezone

import pytest

from pipeline.validation import InvalidEvent, parse_event

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.mark.parametrize("raw", [b"{oops", b"[]", b"{}", b"\xff", None])
def test_garbage_is_rejected(raw):
    with pytest.raises(InvalidEvent):
        parse_event(raw)


@pytest.mark.parametrize("field,value", [("speed_kmh", -1), ("speed_kmh", "fast"),
                                         ("speed_kmh", True), ("speed_kmh", float("nan")),
                                         ("event_time", "2026-01-01T00:00:00"), ("courier_id", 7)])
def test_bad_values_are_rejected(field, value):
    data = {"event_id": str(uuid.uuid4()), "event_time": T0.isoformat(),
            "courier_id": "courier-001", "speed_kmh": 1, field: value}
    with pytest.raises(InvalidEvent):
        parse_event(json.dumps(data).encode())


@pytest.mark.parametrize("field,value", [("event_time", "2099-01-01T00:00:00+00:00"),
                                         ("courier_id", "courier-\u0661\u0662\u0663")])
def test_future_time_and_non_ascii_digits_are_rejected(field, value):
    """One future timestamp must never be able to move a watermark."""
    data = {"event_id": str(uuid.uuid4()), "event_time": T0.isoformat(),
            "courier_id": "courier-001", "speed_kmh": 1, field: value}
    with pytest.raises(InvalidEvent):
        parse_event(json.dumps(data).encode())
