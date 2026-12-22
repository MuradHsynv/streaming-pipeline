"""Tumbling windows and lateness. Pure logic: no Kafka, no database.

Watermark (per courier) = newest event_time seen for that courier - allowed lateness.
A window [start, start + size) is CLOSED once watermark >= start + size.
An event whose window is already closed is late.
The watermark is per courier so the result does not depend on how partitions interleave.
"""
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pipeline.validation import Event


def window_start(when: datetime, size: int) -> datetime:
    """Start of the tumbling window (aligned to the Unix epoch) that contains `when`."""
    seconds = int(when.timestamp() // size) * size
    return datetime.fromtimestamp(seconds, tz=timezone.utc)


@dataclass
class BatchResult:
    """Everything one batch changes, ready to be written in a single transaction."""
    accepted: list = field(default_factory=list)   # (Event, window_start)
    late: list = field(default_factory=list)       # (Event, window_start)
    deltas: dict = field(default_factory=dict)     # (courier, window_start) -> [count, total]
    max_seen: dict = field(default_factory=dict)   # courier -> newest event_time


def process(events: list[Event], max_seen: dict, seen_ids: set,
            size: int, lateness: int) -> BatchResult:
    """Classify events in arrival order.

    events   -- valid events in the order Kafka delivered them
    max_seen -- courier -> newest event_time already committed
    seen_ids -- event_ids already committed (accepted or late); these are skipped
    """
    result = BatchResult(max_seen=dict(max_seen))
    seen = set(seen_ids)  # copy, so the caller's data is not modified
    for event in events:
        if event.event_id in seen:
            continue      # redelivery or duplicate: has no effect at all
        seen.add(event.event_id)

        start = window_start(event.event_time, size)
        newest = result.max_seen.get(event.courier_id)
        if newest is not None and newest - timedelta(seconds=lateness) >= start + timedelta(seconds=size):
            result.late.append((event, start))
            continue

        result.accepted.append((event, start))
        delta = result.deltas.setdefault((event.courier_id, start), [0, Decimal(0)])
        delta[0] += 1
        delta[1] += event.speed_kmh
        if newest is None or event.event_time > newest:
            result.max_seen[event.courier_id] = event.event_time
    return result
