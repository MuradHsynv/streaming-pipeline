"""Windowing and lateness, no broker or database."""
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pipeline.validation import Event
from pipeline.windowing import process

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def event(seconds, speed=10):
    """A valid event `seconds` after T0."""
    return Event(str(uuid.uuid4()), T0 + timedelta(seconds=seconds), "courier-001", Decimal(speed))


def test_count_and_total_per_window():
    result = process([event(1, 10), event(2, 20), event(31, 5)], {}, set(), 30, 10)
    assert result.deltas[("courier-001", T0)] == [2, Decimal(30)]
    assert len(result.deltas) == 2


def test_event_within_allowance_updates_its_window():
    result = process([event(39), event(29)], {}, set(), 30, 10)  # watermark 29 < window end 30
    assert len(result.accepted) == 2 and not result.late


def test_event_after_close_is_late():
    result = process([event(40), event(29)], {}, set(), 30, 10)  # watermark 30 = window end
    assert len(result.late) == 1 and len(result.accepted) == 1


def test_redelivery_changes_nothing():
    batch = [event(1), event(2)]
    first = process(batch, {}, set(), 30, 10)
    again = process(batch, first.max_seen, {e.event_id for e in batch}, 30, 10)
    assert not again.accepted and not again.late and not again.deltas
