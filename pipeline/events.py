"""Seeded courier-speed simulator with fault injection. Same seed -> same stream."""
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

from pipeline.config import Settings

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _corrupt(event: dict, rng: random.Random, index: int) -> str:
    """Return a broken version of an event. `index` keeps every broken payload unique."""
    kind = rng.choice(["bad_json", "missing", "type", "time", "range"])
    if kind == "bad_json":
        return f'{{"broken": {index}, '
    bad = dict(event)
    if kind == "missing":
        del bad["speed_kmh"]
    elif kind == "type":
        bad["speed_kmh"] = "fast"
    elif kind == "time":
        bad["event_time"] = "yesterday"
    else:
        bad["speed_kmh"] = -5
    return json.dumps(bad)


def build_stream(cfg: Settings) -> list[dict]:
    """Create all messages in the order they will be sent.

    Each item is {"offset": seconds after start at which it "arrives", "key": ..., "value": ...}.
    A delayed event keeps its original event_time but arrives later.
    """
    rng = random.Random(cfg.seed)
    stream = []
    index = 0
    for tick in range(0, cfg.duration, cfg.interval):
        for number in range(1, cfg.couriers + 1):
            courier = f"courier-{number:03d}"
            event = {
                "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                "event_time": (START + timedelta(seconds=tick)).isoformat(),
                "courier_id": courier,
                "speed_kmh": round(rng.uniform(0, 60), 2),
            }
            delay, roll = 0.0, rng.random()
            if roll < cfg.too_late_share:        # arrives after its window has closed
                delay = cfg.window + cfg.lateness + rng.uniform(cfg.interval, cfg.window)
            elif roll < cfg.too_late_share + cfg.out_of_order_share:  # out of order, within allowance
                delay = rng.uniform(cfg.interval + 0.5, max(cfg.lateness, cfg.interval + 1))
            broken = rng.random() < cfg.malformed_share
            value = _corrupt(event, rng, index) if broken else json.dumps(event)
            stream.append({"offset": round(tick + delay, 3), "key": courier, "value": value})
            index += 1
    stream.sort(key=lambda item: item["offset"])  # stable sort: ties keep generation order
    return stream
